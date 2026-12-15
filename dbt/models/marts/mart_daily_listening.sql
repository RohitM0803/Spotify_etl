select
    calendar.date_key,
    calendar.date_day,
    calendar.year,
    calendar.month,
    calendar.month_name,
    calendar.day_of_week,
    calendar.day_name,
    calendar.is_weekend,
    count(*)::bigint as play_events,
    count(distinct fact.track_key)::bigint as unique_tracks
from {{ ref('fact_plays') }} as fact
join {{ ref('dim_date') }} as calendar
    on calendar.date_key = fact.date_key
group by
    calendar.date_key, calendar.date_day, calendar.year, calendar.month,
    calendar.month_name, calendar.day_of_week, calendar.day_name, calendar.is_weekend
