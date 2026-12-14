with observations as (
    select
        season,
        player_id,
        player_name,
        slot,
        extracted_at,
        price,
        ownership_pct,
        date_from_unix_date(cast(floor(unix_seconds(extracted_at) / 86400) as int)) as observation_date
    from {{ source('fpl_silver', 'silver_player_snapshots') }}
),

ranked_observations as (
    select
        *,
        row_number() over (
            partition by season, player_id, observation_date
            order by extracted_at desc, slot desc
        ) as observation_rank
    from observations
)

select season, player_id, player_name, observation_date, extracted_at, price, ownership_pct
from ranked_observations
where observation_rank = 1
