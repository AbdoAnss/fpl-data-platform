select
    xxhash64(cast(season as string), cast(gameweek_id as int)) as gameweek_key,
    season,
    gameweek_id,
    gameweek_name,
    deadline_at,
    is_finished,
    data_checked
from {{ source('fpl_silver', 'silver_gameweeks') }}
