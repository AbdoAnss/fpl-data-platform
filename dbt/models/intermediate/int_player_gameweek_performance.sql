select
    season,
    player_id,
    gameweek_id,
    gameweek_key,
    count(*) as fixtures_reported,
    count_if(minutes > 0) as appearances,
    sum(minutes) as minutes,
    sum(goals) as goals,
    sum(assists) as assists,
    case
        when count_if(minutes > 0 and expected_goals is null) = 0
        then sum(case when minutes > 0 then expected_goals else 0 end)
    end as expected_goals,
    sum(points) as points
from {{ ref('fact_player_performance') }}
group by season, player_id, gameweek_id, gameweek_key
