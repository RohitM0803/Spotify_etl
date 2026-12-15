select
    played_at at time zone 'UTC' as played_at_utc,
    track_id,
    track_name,
    album_id,
    album_name,
    duration_ms,
    artist_ids,
    artist_names,
    context_type,
    context_uri,
    source_run_id,
    ingested_at
from {{ source('spotify_silver', 'plays') }}
