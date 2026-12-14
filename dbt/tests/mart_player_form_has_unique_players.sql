select season, player_id
from {{ ref('mart_player_form') }}
group by season, player_id
having count(*) > 1
