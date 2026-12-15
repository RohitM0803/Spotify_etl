import json

from spotify_pipeline.transform import transform_raw_pages


def _play(*, played_at="2026-12-15T10:00:00.000Z", track_id="track-1", track_name="Song"):
    return {
        "played_at": played_at,
        "track": {
            "id": track_id,
            "name": track_name,
            "duration_ms": 180000,
            "album": {"id": "album-1", "name": "Album"},
            "artists": [{"id": "artist-1", "name": "Artist"}],
        },
        "context": {"type": "playlist", "uri": "spotify:playlist:synthetic"},
    }


def _page(items):
    return json.dumps({"items": items}).encode()


def test_flattens_event_and_normalizes_timestamp_to_utc():
    result = transform_raw_pages([_page([_play(played_at="2026-12-15T15:30:00+05:30")])])

    assert result.source_count == 1
    assert len(result.valid_records) == 1
    assert result.valid_records[0]["played_at"] == "2026-12-15T10:00:00+00:00"
    assert result.valid_records[0]["artist_ids"] == ["artist-1"]
    assert result.valid_records[0]["album_id"] == "album-1"
    assert result.rejected_records == []


def test_repeated_track_at_different_times_is_two_valid_events():
    result = transform_raw_pages(
        [_page([_play(played_at="2026-12-15T10:00:00Z"), _play(played_at="2026-12-15T10:05:00Z")])]
    )
    assert len(result.valid_records) == 2
    assert result.rejected_records == []


def test_candidate_key_collision_rejects_all_colliding_rows():
    first = _play()
    second = _play()
    second["context"] = {"type": "album", "uri": "spotify:album:synthetic"}
    result = transform_raw_pages([_page([first, second])])

    assert result.valid_records == []
    assert len(result.rejected_records) == 2
    assert all("candidate_key_collision" in row["reason_codes"] for row in result.rejected_records)


def test_invalid_and_episode_records_are_rejected_with_reasons():
    invalid_time = _play(played_at="not-a-time")
    no_id = _play(track_id=None)
    naive_time = _play(played_at="2026-12-15T10:00:00")
    malformed_time = _play(played_at=[2026, 12, 15])
    episode = {"played_at": "2026-12-15T10:00:00Z", "episode": {"id": "episode-1"}}
    result = transform_raw_pages([_page([invalid_time, no_id, naive_time, malformed_time, episode])])

    assert len(result.valid_records) == 0
    reasons = [set(row["reason_codes"]) for row in result.rejected_records]
    assert "invalid_played_at" in reasons[0]
    assert "missing_track_id" in reasons[1]
    assert "invalid_played_at" in reasons[2]
    assert "invalid_played_at" in reasons[3]
    assert "unsupported_episode" in reasons[4]


def test_empty_api_page_is_a_valid_empty_batch():
    result = transform_raw_pages([_page([])])
    assert result.source_count == 0
    assert result.valid_records == []
    assert result.rejected_records == []
