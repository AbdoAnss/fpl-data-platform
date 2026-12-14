with performances_with_club as (
    select
        player.player_key,
        performance.season,
        performance.player_id,
        performance.fixture_id,
        performance.gameweek_id,
        performance.opponent_team_id,
        performance.was_home,
        performance.kickoff_at,
        performance.minutes,
        performance.goals_scored as goals,
        performance.assists,
        performance.expected_goals,
        performance.expected_assists,
        performance.total_points as points,
        performance.extracted_at,
        performance.bronze_key,
        fixture.fixture_key,
        case
            when performance.was_home then fixture.home_team_id
            when not performance.was_home then fixture.away_team_id
        end as team_id
    from {{ source('fpl_silver', 'silver_player_performances') }} as performance
    left join {{ ref('dim_player') }} as player
        on performance.season = player.season
        and performance.player_id = player.player_id
    left join {{ ref('dim_fixture') }} as fixture
        on performance.season = fixture.season
        and performance.fixture_id = fixture.fixture_id
)

select
    performance.*,
    club.team_key,
    opponent.team_key as opponent_team_key,
    gameweek.gameweek_key
from performances_with_club as performance
left join {{ ref('dim_team') }} as club
    on performance.season = club.season
    and performance.team_id = club.team_id
left join {{ ref('dim_team') }} as opponent
    on performance.season = opponent.season
    and performance.opponent_team_id = opponent.team_id
left join {{ ref('dim_gameweek') }} as gameweek
    on performance.season = gameweek.season
    and performance.gameweek_id = gameweek.gameweek_id
