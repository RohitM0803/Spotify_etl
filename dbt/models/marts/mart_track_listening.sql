select
    track.track_key,
    track.track_id,
    track.track_name,
    track.album_name,
    count(*)::bigint as play_events
from {{ ref('fact_plays') }} as fact
join {{ ref('dim_track') }} as track
    on track.track_key = fact.track_key
group by track.track_key, track.track_id, track.track_name, track.album_name
