"""Capture and publish a daily batch of fixture-level player performances."""

import os
import subprocess
from datetime import UTC, datetime, timedelta

from airflow.exceptions import AirflowNotFoundException
from airflow.sdk import DAG, Connection, CronTriggerTimetable, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from databricks_handoff import publish_player_histories
from infrastructure.ingest_player_histories import capture_player_histories

PLAYER_LIMIT = 20


@task(execution_timeout=timedelta(minutes=3))
def capture_roster() -> dict[str, str]:
    dag_run = get_current_context()["dag_run"]
    run_time = dag_run.run_after.astimezone(UTC).replace(microsecond=0)
    slot = (dag_run.conf or {}).get("slot", run_time.strftime("%Y-%m-%dT%H:%M:%SZ"))
    slot = datetime.strptime(slot, "%Y-%m-%dT%H:%M:%SZ").strftime("%Y-%m-%dT%H:%M:%SZ")
    season = os.environ["FPL_SEASON"]
    subprocess.run([
        "fpl-ingest", "bootstrap", "--season", season, "--slot", slot,
        "--run-id", dag_run.run_id,
    ], check=True)
    return {"season": season, "slot": slot}


@task(execution_timeout=timedelta(minutes=15))
def capture_histories(roster: dict[str, str]) -> dict:
    dag_run = get_current_context()["dag_run"]
    player_ids = capture_player_histories(
        roster["season"], datetime.fromisoformat(roster["slot"]), PLAYER_LIMIT,
        executable="fpl-ingest", run_id=dag_run.run_id,
    )
    return {**roster, "player_ids": player_ids}


@task(execution_timeout=timedelta(minutes=15))
def publish_performances(capture: dict) -> int:
    try:
        connection = Connection.get("fpl_databricks")
    except AirflowNotFoundException as exc:
        raise AirflowSkipException("Configure fpl_databricks to enable cloud Silver.") from exc
    if not connection.extra_dejson.get("performance_job_id"):
        raise AirflowSkipException("Set performance_job_id in the fpl_databricks connection.")
    dag_run = get_current_context()["dag_run"]
    return publish_player_histories(capture, dag_run.run_id, connection)


with DAG(
    dag_id="fpl_daily_player_performances",
    description="Capture player histories and publish fixture-grain Silver to Databricks",
    schedule=CronTriggerTimetable("15 6 * * *", timezone="UTC"),
    start_date=datetime(2026, 8, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["fpl", "silver"],
) as dag:
    roster = capture_roster()
    histories = capture_histories(roster)
    publish_performances(histories)
