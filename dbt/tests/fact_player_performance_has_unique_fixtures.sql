select season, player_id, fixture_id
from {{ ref('fact_player_performance') }}
group by season, player_id, fixture_id
having count(*) > 1
