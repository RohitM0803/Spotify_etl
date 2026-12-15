with artists as (
    select
        id_entry.value as artist_id,
        name_entry.value as artist_name,
        p.ingested_at
    from {{ ref('stg_plays') }} as p
    cross join lateral jsonb_array_elements_text(p.artist_ids)
        with ordinality as id_entry(value, ordinality)
    left join lateral jsonb_array_elements_text(p.artist_names)
        with ordinality as name_entry(value, ordinality)
        on name_entry.ordinality = id_entry.ordinality
)
select
    md5(artist_id) as artist_key,
    artist_id,
    (array_agg(artist_name order by ingested_at desc))[1] as artist_name
from artists
where artist_id is not null
group by artist_id
