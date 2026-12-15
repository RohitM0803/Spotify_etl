"""Resilient client for Spotify's recently played endpoint."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

LOGGER = logging.getLogger(__name__)
RECENTLY_PLAYED_URL = "https://api.spotify.com/v1/me/player/recently-played"


class SpotifyApiError(RuntimeError):
    """Raised when Spotify returns an invalid or unsuccessful response."""


@dataclass(frozen=True)
class RawPage:
    """One original API response page, preserved for Bronze storage."""

    body: bytes
    item_count: int


def build_retrying_session(retries: int = 5) -> requests.Session:
    """Retry safe GETs for transient failures and rate limits."""
    retry = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _validate_next_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != "api.spotify.com":
        raise SpotifyApiError("Spotify returned an unexpected pagination URL")


class RecentlyPlayedClient:
    """Fetch paginated recently played responses while preserving raw JSON."""

    def __init__(
        self,
        *,
        access_token: str,
        max_pages: int = 200,
        session: requests.Session | None = None,
        timeout: tuple[float, float] = (5, 30),
    ) -> None:
        if not access_token:
            raise ValueError("An access token is required")
        if max_pages < 1:
            raise ValueError("max_pages must be at least 1")
        self.access_token = access_token
        self.max_pages = max_pages
        self.session = session or build_retrying_session()
        self.timeout = timeout

    def fetch_since(self, after: datetime) -> list[RawPage]:
        """Fetch pages newer than an aware UTC timestamp, oldest to newest."""
        if after.tzinfo is None or after.utcoffset() is None:
            raise ValueError("The extraction watermark must be timezone-aware")
        after_utc = after.astimezone(timezone.utc)
        after_ms = int(after_utc.timestamp() * 1000)
        url: str | None = RECENTLY_PLAYED_URL
        params: dict[str, Any] | None = {"limit": 50, "after": after_ms}
        headers = {"Authorization": f"Bearer {self.access_token}", "Accept": "application/json"}
        pages: list[RawPage] = []

        while url:
            if len(pages) >= self.max_pages:
                raise SpotifyApiError(
                    f"Response exceeds configured page limit ({self.max_pages}); no partial run accepted"
                )
            _validate_next_url(url)
            try:
                response = self.session.get(
                    url, headers=headers, params=params, timeout=self.timeout
                )
                response.raise_for_status()
            except requests.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else "unknown"
                raise SpotifyApiError(f"Spotify request failed (HTTP {status})") from exc
            except requests.RequestException as exc:
                raise SpotifyApiError("Spotify request failed due to a network error") from exc
            try:
                payload = response.json()
            except ValueError as exc:
                raise SpotifyApiError("Spotify returned malformed JSON") from exc
            if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
                raise SpotifyApiError("Spotify response is missing an items array")
            next_url = payload.get("next")
            if next_url is not None and not isinstance(next_url, str):
                raise SpotifyApiError("Spotify response has an invalid next-page URL")
            if next_url:
                _validate_next_url(next_url)
            pages.append(RawPage(body=response.content, item_count=len(payload["items"])))
            LOGGER.info(
                "Fetched Spotify page %d with %d listening events",
                len(pages), len(payload["items"]),
            )
            url, params = next_url, None
        return pages


def extraction_watermark(
    max_loaded_played_at: datetime | None,
    *,
    lookback_minutes: int,
    initial_lookback_hours: int,
    now: datetime | None = None,
) -> datetime:
    """Derive a UTC API cursor from the successful database high-water mark."""
    if lookback_minutes < 0 or initial_lookback_hours < 1:
        raise ValueError("Lookback values must be non-negative and initial lookback positive")
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    current = current.astimezone(timezone.utc)
    if max_loaded_played_at is None:
        from datetime import timedelta

        return current - timedelta(hours=initial_lookback_hours)
    if max_loaded_played_at.tzinfo is None or max_loaded_played_at.utcoffset() is None:
        raise ValueError("The database watermark must be timezone-aware")
    from datetime import timedelta

    watermark = max_loaded_played_at.astimezone(timezone.utc) - timedelta(minutes=lookback_minutes)
    return min(watermark, current)
