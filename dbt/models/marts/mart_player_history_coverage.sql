select
    run_id,
    season,
    cast(slot as timestamp) as slot,
    slot as slot_utc,
    cast(recorded_at as timestamp) as recorded_at,
    status,
    roster_count,
    never_captured_count,
    due_count,
    requested_limit,
    selected_count,
    verified_count,
    players_with_appearances,
    silver_published,
    silver_run_id,
    report_key
from read_files(
    '{{ var("coverage_volume", "/Volumes/workspace/default/fpl_bronze_lab") }}/audit/player-history',
    format => 'json',
    recursiveFileLookup => true,
    schema => 'run_id string, season string, slot string, recorded_at string,
               status string, roster_count int, never_captured_count int, due_count int,
               requested_limit int, selected_count int, verified_count int,
               players_with_appearances int, silver_published boolean, silver_run_id bigint, report_key string'
)
