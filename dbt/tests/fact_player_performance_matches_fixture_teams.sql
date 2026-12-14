select
    performance.season,
    performance.player_id,
    performance.fixture_id
from {{ ref('fact_player_performance') }} as performance
join {{ ref('dim_fixture') }} as fixture
    on performance.fixture_key = fixture.fixture_key
where not (
    (
        performance.was_home
        and (performance.team_id <=> fixture.home_team_id)
        and (performance.opponent_team_id <=> fixture.away_team_id)
    )
    or (
        not performance.was_home
        and (performance.team_id <=> fixture.away_team_id)
        and (performance.opponent_team_id <=> fixture.home_team_id)
    )
)
