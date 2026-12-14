select season, player_id
from {{ ref('mart_player_goals_vs_xg') }}
group by season, player_id
having count(*) > 1
