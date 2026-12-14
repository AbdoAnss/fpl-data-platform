"""Capture two FPL endpoints at the top of every hour."""

import os
import subprocess
from datetime import UTC, datetime, timedelta

from airflow.exceptions import AirflowNotFoundException
from airflow.sdk import DAG, Connection, CronTriggerTimetable, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from databricks_handoff import publish_bootstrap, publish_fixtures


@task(execution_timeout=timedelta(minutes=3))
def ingest(endpoint: str) -> dict[str, str]:
    dag_run = get_current_context()["dag_run"]

    # A manual run may omit the logical date and have no data interval.
    # Airflow stores run_after once for the run, so each retry gets the same slot.
    run_time = dag_run.run_after.astimezone(UTC)
    hourly_slot = run_time.replace(minute=0, second=0, microsecond=0)
    slot = (dag_run.conf or {}).get("slot", hourly_slot.strftime("%Y-%m-%dT%H:%M:%SZ"))
    season = os.environ["FPL_SEASON"]

    command = [
        "fpl-ingest",
        endpoint,
        "--season", season,
        "--slot", slot,
        "--run-id", dag_run.run_id,
    ]
    # Raise on a failed exit so Airflow can retry this task.
    subprocess.run(command, check=True)
    return {"season": season, "slot": slot}


def databricks_connection() -> Connection:
    try:
        return Connection.get("fpl_databricks")
    except AirflowNotFoundException as exc:
        raise AirflowSkipException("Configure fpl_databricks to enable cloud Silver.") from exc


@task(execution_timeout=timedelta(minutes=15))
def publish_players(capture: dict[str, str]) -> int:
    connection = databricks_connection()
    dag_run = get_current_context()["dag_run"]
    return publish_bootstrap(capture, dag_run.run_id, connection)


@task(execution_timeout=timedelta(minutes=15))
def publish_fixture_states(capture: dict[str, str]) -> int:
    connection = databricks_connection()
    if not connection.extra_dejson.get("fixture_job_id"):
        raise AirflowSkipException("Set fixture_job_id in the fpl_databricks connection.")
    dag_run = get_current_context()["dag_run"]
    return publish_fixtures(capture, dag_run.run_id, connection)


with DAG(
    dag_id="fpl_hourly_ingestion",
    description="Capture FPL snapshots and publish player and fixture Silver to Databricks",
    schedule=CronTriggerTimetable("0 * * * *", timezone="UTC"),
    start_date=datetime(2026, 8, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["fpl", "bronze"],
) as dag:
    bootstrap = ingest.override(task_id="ingest_bootstrap")("bootstrap")
    fixtures = ingest.override(task_id="ingest_fixtures")("fixtures")
    publish_players(bootstrap)
    publish_fixture_states(fixtures)
