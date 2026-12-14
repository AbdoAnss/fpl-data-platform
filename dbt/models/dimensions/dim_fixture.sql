select
    xxhash64(cast(season as string), cast(fixture_id as int)) as fixture_key,
    season,
    fixture_id,
    gameweek_id,
    kickoff_at,
    home_team_id,
    away_team_id,
    status
from {{ source('fpl_silver', 'silver_fixtures') }}
