with observations as (
    select
        season,
        player_id,
        player_name,
        price,
        slot,
        extracted_at,
        cast(extracted_at as date) as observation_date
    from {{ source('fpl_silver', 'silver_player_snapshots') }}
),

ranked_snapshots as (
    select
        *,
        row_number() over (
            partition by season, player_id, observation_date
            order by extracted_at desc, slot desc
        ) as observation_rank
    from observations
),

daily_prices as (
    select
        season,
        player_id,
        player_name,
        observation_date,
        extracted_at,
        price
    from ranked_snapshots
    where observation_rank = 1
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
