select season, player_id, gameweek_id
from {{ ref('int_player_gameweek_performance') }}
group by season, player_id, gameweek_id
having count(*) > 1
