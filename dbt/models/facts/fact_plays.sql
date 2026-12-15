select
    md5(played_at_utc::text || '|' || track_id) as play_key,
    played_at_utc,
    to_char(played_at_utc::date, 'YYYYMMDD')::integer as date_key,
    md5(track_id) as track_key,
    track_id,
    extract(hour from played_at_utc)::integer as hour_utc,
    extract(isodow from played_at_utc)::integer as day_of_week,
    1::integer as play_events,
    duration_ms as track_duration_ms
from {{ ref('stg_plays') }}
