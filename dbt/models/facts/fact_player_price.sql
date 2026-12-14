select
    player.player_key,
    day.date_key,
    observation.season,
    observation.player_id,
    observation.player_name as observed_player_name,
    observation.observation_date,
    observation.extracted_at,
    observation.price
from {{ ref('int_daily_player_observations') }} as observation
left join {{ ref('dim_player') }} as player
    on observation.season = player.season and observation.player_id = player.player_id
left join {{ ref('dim_date') }} as day
    on observation.observation_date = day.calendar_date
