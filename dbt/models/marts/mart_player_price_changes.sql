with daily_prices as (
    select
        season,
        player_id,
        observed_player_name as player_name,
        observation_date,
        extracted_at,
        price
    from {{ ref('fact_player_price') }}
),

price_history as (
    select
        *,
        lag(observation_date) over (
            partition by season, player_id
            order by observation_date
        ) as previous_observation_date,
        lag(price) over (
            partition by season, player_id
            order by observation_date
        ) as previous_price
    from daily_prices
)

select
    season,
    player_id,
    player_name,
    observation_date,
    extracted_at,
    price,
    previous_observation_date,
    previous_price,
    price - previous_price as price_change
from price_history
