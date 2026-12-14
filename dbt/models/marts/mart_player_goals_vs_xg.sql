with season_totals as (
    select
        season,
        player_id,
        player_key,
        count(*) as appearances,
        sum(goals) as goals,
        case
            when count(expected_goals) = count(*) then sum(expected_goals)
        end as expected_goals
    from {{ ref('fact_player_performance') }}
    where minutes > 0
    group by season, player_id, player_key
)

select
    totals.season,
    totals.player_id,
    totals.appearances,
    totals.goals,
    totals.expected_goals,
    totals.goals - totals.expected_goals as goals_above_xg,
    player.player_name
from season_totals as totals
left join {{ ref('dim_player') }} as player
    on totals.player_key = player.player_key
