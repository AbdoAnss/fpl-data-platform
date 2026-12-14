with observation_bounds as (
    select min(observation_date) as first_day, max(observation_date) as last_day
    from {{ ref('int_daily_player_observations') }}
),

calendar as (
    select explode(sequence(first_day, last_day, interval 1 day)) as calendar_date
    from observation_bounds
)

select
    cast(date_format(calendar_date, 'yyyyMMdd') as int) as date_key,
    calendar_date,
    year(calendar_date) as calendar_year,
    month(calendar_date) as calendar_month,
    dayofmonth(calendar_date) as day_of_month
from calendar
