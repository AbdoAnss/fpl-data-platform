select
    xxhash64(cast(season as string), cast(team_id as int)) as team_key,
    season,
    team_id,
    team_name,
    team_short_name
from {{ source('fpl_silver', 'silver_teams') }}
