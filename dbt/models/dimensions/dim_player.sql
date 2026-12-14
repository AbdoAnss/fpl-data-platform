with ranked_snapshots as (
    select
        season,
        player_id,
        player_name,
        extracted_at,
        row_number() over (
            partition by season, player_id
            order by extracted_at desc, slot desc
        ) as observation_rank
    from {{ source('fpl_silver', 'silver_player_snapshots') }}
)

select
    xxhash64(cast(season as string), cast(player_id as int)) as player_key,
    season,
    player_id,
    player_name,
    extracted_at as profile_observed_at
from ranked_snapshots
where observation_rank = 1
