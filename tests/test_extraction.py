import json
from datetime import datetime, timezone

import pytest
import requests

from spotify_pipeline.extraction import (
    RecentlyPlayedClient,
    SpotifyApiError,
    build_retrying_session,
    extraction_watermark,
)


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code
        self.content = json.dumps(payload).encode()

    def json(self):
        return self.payload

    def raise_for_status(self):
        if self.status_code >= 400:
            error = requests.HTTPError(response=self)
            raise error


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.responses.pop(0)


def test_fetches_paginated_responses_and_keeps_original_json():
    next_url = "https://api.spotify.com/v1/me/player/recently-played?before=123"
    first = FakeResponse({"items": [{"id": "a"}], "next": next_url})
    second = FakeResponse({"items": [{"id": "b"}], "next": None})
    session = FakeSession([first, second])
    client = RecentlyPlayedClient(access_token="test-token", session=session)
    watermark = datetime(2026, 1, 1, tzinfo=timezone.utc)

    pages = client.fetch_since(watermark)

    assert [page.item_count for page in pages] == [1, 1]
    assert json.loads(pages[0].body) == first.payload
    assert len(session.calls) == 2
    assert session.calls[0][1]["params"]["limit"] == 50
    assert session.calls[0][1]["params"]["after"] == int(watermark.timestamp() * 1000)
    assert session.calls[1][1]["params"] is None


def test_rejects_naive_watermarks():
    client = RecentlyPlayedClient(access_token="test-token", session=FakeSession([]))
    with pytest.raises(ValueError, match="timezone-aware"):
        client.fetch_since(datetime(2026, 1, 1))


def test_rejects_malformed_api_shape():
    client = RecentlyPlayedClient(
        access_token="test-token", session=FakeSession([FakeResponse({"tracks": []})])
    )
    with pytest.raises(SpotifyApiError, match="items array"):
        client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_validates_http_status_before_reading_response_body():
    client = RecentlyPlayedClient(
        access_token="test-token",
        session=FakeSession([FakeResponse({"error": "expired"}, status_code=401)]),
    )
    with pytest.raises(SpotifyApiError, match="HTTP 401"):
        client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_rejects_malformed_json_response():
    class InvalidJson(FakeResponse):
        def json(self):
            raise ValueError("invalid json")

    client = RecentlyPlayedClient(
        access_token="test-token", session=FakeSession([InvalidJson({})])
    )
    with pytest.raises(SpotifyApiError, match="malformed JSON"):
        client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_rejects_untrusted_pagination_url():
    client = RecentlyPlayedClient(
        access_token="test-token",
        session=FakeSession([FakeResponse({"items": [], "next": "https://evil.example/steal"})]),
    )
    with pytest.raises(SpotifyApiError, match="pagination URL"):
        client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_fails_instead_of_returning_partial_results_when_page_limit_hit():
    next_url = "https://api.spotify.com/v1/me/player/recently-played?before=123"
    client = RecentlyPlayedClient(
        access_token="test-token",
        max_pages=1,
        session=FakeSession([FakeResponse({"items": [], "next": next_url})]),
    )
    with pytest.raises(SpotifyApiError, match="page limit"):
        client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_watermark_uses_successful_load_and_overlap():
    loaded = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    now = datetime(2026, 1, 1, 13, tzinfo=timezone.utc)
    actual = extraction_watermark(
        loaded, lookback_minutes=10, initial_lookback_hours=24, now=now
    )
    assert actual == datetime(2026, 1, 1, 11, 50, tzinfo=timezone.utc)


def test_initial_watermark_uses_configured_lookback():
    now = datetime(2026, 1, 1, 13, tzinfo=timezone.utc)
    actual = extraction_watermark(
        None, lookback_minutes=10, initial_lookback_hours=24, now=now
    )
    assert actual == datetime(2025, 12, 31, 13, tzinfo=timezone.utc)


def test_http_client_retries_transient_statuses_and_honors_retry_after():
    session = build_retrying_session(retries=3)
    retry = session.get_adapter("https://api.spotify.com").max_retries
    assert {429, 500, 502, 503, 504}.issubset(set(retry.status_forcelist))
    assert retry.respect_retry_after_header is True
    assert retry.allowed_methods == frozenset({"GET"})


def test_empty_spotify_response_is_preserved_as_an_empty_page():
    client = RecentlyPlayedClient(
        access_token="test-token", session=FakeSession([FakeResponse({"items": [], "next": None})])
    )
    pages = client.fetch_since(datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert len(pages) == 1
    assert pages[0].item_count == 0
    assert json.loads(pages[0].body)["items"] == []
