with season_totals as (
    select
        season,
        player_id,
        count(*) as appearances,
        sum(goals_scored) as goals,
        case
            when count(expected_goals) = count(*) then sum(expected_goals)
        end as expected_goals
    from {{ source('fpl_silver', 'silver_player_performances') }}
    where minutes > 0
    group by season, player_id
)

select
    season,
    player_id,
    appearances,
    goals,
    expected_goals,
    goals - expected_goals as goals_above_xg
from season_totals
