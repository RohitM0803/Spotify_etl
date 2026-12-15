with ranked_tracks as (
    select
        track_id,
        track_name,
        album_id,
        album_name,
        duration_ms,
        row_number() over (
            partition by track_id
            order by ingested_at desc, played_at_utc desc, track_name
        ) as row_num
    from {{ ref('stg_plays') }}
)
select
    md5(track_id) as track_key,
    track_id,
    track_name,
    album_id,
    album_name,
    duration_ms
from ranked_tracks
where row_num = 1
