select played_at, track_id
from {{ source('spotify_silver', 'plays') }}
group by played_at, track_id
having count(*) > 1
