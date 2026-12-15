"""Flatten and validate raw Spotify play-history API responses."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Iterable

import pandas as pd

LOGGER = logging.getLogger(__name__)

VALID_COLUMNS = [
    "played_at",
    "track_id",
    "track_name",
    "album_id",
    "album_name",
    "duration_ms",
    "artist_ids",
    "artist_names",
    "context_type",
    "context_uri",
]


class TransformationError(RuntimeError):
    """Raised when raw Bronze input cannot be interpreted safely."""


@dataclass(frozen=True)
class TransformResult:
    valid_records: list[dict[str, Any]]
    rejected_records: list[dict[str, Any]]
    source_count: int


def _flatten_item(item: Any, *, page_number: int, item_number: int) -> dict[str, Any]:
    """Flatten only supported fields while retaining the source item for rejects."""
    source = item if isinstance(item, dict) else {"value": item}
    reasons: list[str] = []
    track = source.get("track") if isinstance(source, dict) else None
    if not isinstance(track, dict):
        episode = source.get("episode") if isinstance(source, dict) else None
        reasons.append("unsupported_episode" if isinstance(episode, dict) else "missing_track_object")
        track = {}

    played_at = source.get("played_at") if isinstance(source, dict) else None
    track_id = track.get("id")
    track_name = track.get("name")
    if not isinstance(track_id, str) or not track_id.strip():
        reasons.append("missing_track_id")
    if not isinstance(track_name, str) or not track_name.strip():
        reasons.append("missing_track_name")

    try:
        parsed_played_at = pd.Timestamp(played_at) if isinstance(played_at, str) else pd.NaT
    except (TypeError, ValueError, OverflowError):
        parsed_played_at = pd.NaT
    if pd.isna(parsed_played_at) or parsed_played_at.tzinfo is None:
        reasons.append("invalid_played_at")
        parsed_played_at = pd.NaT
    else:
        parsed_played_at = parsed_played_at.tz_convert("UTC")

    duration = track.get("duration_ms")
    duration_ms: int | None = None
    if duration is not None:
        if isinstance(duration, bool) or not isinstance(duration, int) or duration < 0:
            reasons.append("invalid_duration_ms")
        else:
            duration_ms = duration

    album = track.get("album") if isinstance(track.get("album"), dict) else {}
    album_id = album.get("id")
    album_name = album.get("name")
    artists = track.get("artists")
    if not isinstance(artists, list):
        if artists is not None:
            reasons.append("invalid_artists")
        artists = []
    artist_ids: list[str] = []
    artist_names: list[str] = []
    for artist in artists:
        if not isinstance(artist, dict):
            reasons.append("invalid_artist")
            continue
        artist_id, artist_name = artist.get("id"), artist.get("name")
        if isinstance(artist_id, str) and artist_id and isinstance(artist_name, str) and artist_name:
            artist_ids.append(artist_id)
            artist_names.append(artist_name)
        else:
            reasons.append("invalid_artist")

    context = source.get("context") if isinstance(source.get("context"), dict) else {}
    flat = {
        "played_at": (
            parsed_played_at.isoformat() if not pd.isna(parsed_played_at) else played_at
        ),
        "track_id": track_id,
        "track_name": track_name,
        "album_id": album_id if isinstance(album_id, str) else None,
        "album_name": album_name if isinstance(album_name, str) else None,
        "duration_ms": duration_ms,
        "artist_ids": artist_ids,
        "artist_names": artist_names,
        "context_type": context.get("type") if isinstance(context.get("type"), str) else None,
        "context_uri": context.get("uri") if isinstance(context.get("uri"), str) else None,
    }
    return {
        "page_number": page_number,
        "item_number": item_number,
        "flat": flat,
        "reasons": reasons,
        "source": source,
    }


def transform_raw_pages(raw_pages: Iterable[bytes]) -> TransformResult:
    """Validate event-level plays; keep rejected source items with reason codes."""
    candidates: list[dict[str, Any]] = []
    source_count = 0
    for page_number, body in enumerate(raw_pages, start=1):
        try:
            payload = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransformationError(f"Bronze page {page_number} contains invalid JSON") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise TransformationError(f"Bronze page {page_number} is missing an items array")
        for item_number, item in enumerate(payload["items"], start=1):
            source_count += 1
            candidates.append(
                _flatten_item(item, page_number=page_number, item_number=item_number)
            )

    reasons_by_index = [list(candidate["reasons"]) for candidate in candidates]
    composite_keys: list[tuple[str, str] | None] = []
    for candidate, reasons in zip(candidates, reasons_by_index):
        flat = candidate["flat"]
        if "missing_track_id" in reasons or "invalid_played_at" in reasons:
            composite_keys.append(None)
        else:
            composite_keys.append((flat["played_at"], flat["track_id"]))

    key_counts: dict[tuple[str, str], int] = {}
    for key in composite_keys:
        if key is not None:
            key_counts[key] = key_counts.get(key, 0) + 1
    for index, key in enumerate(composite_keys):
        if key is not None and key_counts[key] > 1:
            reasons_by_index[index].append("candidate_key_collision")

    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for candidate, reasons in zip(candidates, reasons_by_index):
        if reasons:
            rejected.append(
                {
                    "page_number": candidate["page_number"],
                    "item_number": candidate["item_number"],
                    "reason_codes": sorted(set(reasons)),
                    "source_item": candidate["source"],
                }
            )
        else:
            valid.append(candidate["flat"])

    frame = pd.DataFrame.from_records(valid, columns=VALID_COLUMNS)
    if not frame.empty:
        frame["played_at"] = pd.to_datetime(frame["played_at"], utc=True, errors="raise")
        frame["track_id"] = frame["track_id"].astype("string")
        frame["track_name"] = frame["track_name"].astype("string")
        frame = frame.sort_values(["played_at", "track_id"], kind="stable")
        valid = frame.assign(played_at=frame["played_at"].map(lambda value: value.isoformat()))
        valid = valid.to_dict(orient="records")

    LOGGER.info(
        "Validated %d source events: %d valid, %d rejected",
        source_count, len(valid), len(rejected),
    )
    return TransformResult(valid_records=valid, rejected_records=rejected, source_count=source_count)
