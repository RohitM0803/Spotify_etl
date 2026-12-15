with track_artists as (
    select distinct
        p.track_id,
        id_entry.value as artist_id
    from {{ ref('stg_plays') }} as p
    cross join lateral jsonb_array_elements_text(p.artist_ids)
        with ordinality as id_entry(value, ordinality)
)
select
    md5(track_id || '|' || artist_id) as track_artist_key,
    md5(track_id) as track_key,
    md5(artist_id) as artist_key,
    track_id,
    artist_id
from track_artists
where artist_id is not null
