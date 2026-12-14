with completed_gameweeks as (
    select
        season,
        gameweek_id,
        gameweek_key,
        row_number() over (partition by season order by gameweek_id desc) as completion_rank
    from {{ ref('dim_gameweek') }}
    where is_finished
),

recent_gameweeks as (
    select season, gameweek_id, gameweek_key
    from completed_gameweeks
    where completion_rank <= 5
),

form_window as (
    select
        season,
        min(gameweek_id) as first_gameweek_id,
        max(gameweek_id) as last_gameweek_id,
        count(*) as gameweeks_in_window
    from recent_gameweeks
    group by season
),

player_totals as (
    select
        performance.season,
        performance.player_id,
        count(*) as gameweeks_with_history,
        sum(performance.fixtures_reported) as fixtures_reported,
        sum(performance.appearances) as appearances,
        sum(performance.minutes) as minutes,
        sum(performance.goals) as goals,
        sum(performance.assists) as assists,
        case
            when count(performance.expected_goals) = count(*) then sum(performance.expected_goals)
        end as expected_goals,
        sum(performance.points) as points
    from {{ ref('int_player_gameweek_performance') }} as performance
    join recent_gameweeks as gameweek
        on performance.season = gameweek.season
        and performance.gameweek_key = gameweek.gameweek_key
    group by performance.season, performance.player_id
)

select
    totals.season,
    totals.player_id,
    player.player_name,
    bounds.first_gameweek_id,
    bounds.last_gameweek_id,
    bounds.gameweeks_in_window,
    totals.gameweeks_with_history,
    totals.fixtures_reported,
    totals.appearances,
    totals.minutes,
    totals.goals,
    totals.assists,
    totals.expected_goals,
    totals.points
from player_totals as totals
join form_window as bounds on totals.season = bounds.season
left join {{ ref('dim_player') }} as player
    on totals.season = player.season
    and totals.player_id = player.player_id
