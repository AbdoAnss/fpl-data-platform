select season, player_id, observation_date
from {{ ref('mart_player_price_changes') }}
group by season, player_id, observation_date
having count(*) > 1
