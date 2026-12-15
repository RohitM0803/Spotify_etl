select
    artist.artist_key,
    artist.artist_id,
    artist.artist_name,
    count(distinct fact.play_key)::bigint as play_events
from {{ ref('fact_plays') }} as fact
join {{ ref('bridge_track_artist') }} as bridge
    on bridge.track_key = fact.track_key
join {{ ref('dim_artist') }} as artist
    on artist.artist_key = bridge.artist_key
group by artist.artist_key, artist.artist_id, artist.artist_name
