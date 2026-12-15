with date_bounds as (
    select
        min(played_at_utc::date) as first_date,
        max(played_at_utc::date) as last_date
    from {{ ref('stg_plays') }}
)
select
    to_char(calendar_date::date, 'YYYYMMDD')::integer as date_key,
    calendar_date::date as date_day,
    extract(year from calendar_date)::integer as year,
    extract(quarter from calendar_date)::integer as quarter,
    extract(month from calendar_date)::integer as month,
    to_char(calendar_date, 'FMMonth') as month_name,
    extract(day from calendar_date)::integer as day_of_month,
    extract(isodow from calendar_date)::integer as day_of_week,
    to_char(calendar_date, 'FMDay') as day_name,
    extract(isodow from calendar_date) in (6, 7) as is_weekend
from date_bounds
cross join lateral generate_series(
    date_bounds.first_date::timestamp,
    date_bounds.last_date::timestamp,
    interval '1 day'
) as calendar_date
