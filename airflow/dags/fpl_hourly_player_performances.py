"""Capture and publish an hourly batch of fixture-level player performances."""

import os
import subprocess
from datetime import UTC, datetime, timedelta

from airflow.exceptions import AirflowNotFoundException
from airflow.sdk import DAG, Connection, CronTriggerTimetable, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from databricks_handoff import publish_player_histories
from infrastructure.bronze import bronze_client
from infrastructure.ingest_player_histories import capture_selected_histories, plan_due_player_histories
from player_history_coverage import mirror_coverage, save_coverage

PLAYER_LIMIT = 80


def collection_slot(dag_run) -> str:
    run_time = dag_run.run_after.astimezone(UTC).replace(microsecond=0)
    slot = (dag_run.conf or {}).get("slot", run_time.strftime("%Y-%m-%dT%H:%M:%SZ"))
    return datetime.strptime(slot, "%Y-%m-%dT%H:%M:%SZ").strftime("%Y-%m-%dT%H:%M:%SZ")


@task(execution_timeout=timedelta(minutes=3))
def capture_roster() -> dict[str, str]:
    dag_run = get_current_context()["dag_run"]
    slot = collection_slot(dag_run)
    season = os.environ["FPL_SEASON"]
    subprocess.run([
        "fpl-ingest", "bootstrap", "--season", season, "--slot", slot,
        "--run-id", dag_run.run_id,
    ], check=True)
    return {"season": season, "slot": slot}


@task(execution_timeout=timedelta(minutes=3))
def plan_histories(roster: dict[str, str]) -> dict:
    return plan_due_player_histories(roster["season"], datetime.fromisoformat(roster["slot"]), PLAYER_LIMIT)


@task(execution_timeout=timedelta(minutes=15))
def capture_histories(plan: dict) -> dict:
    dag_run = get_current_context()["dag_run"]
    completed = capture_selected_histories(
        plan, executable="fpl-ingest", run_id=dag_run.run_id, continue_on_missing=True,
    )
    return {**plan, "player_ids": completed, "partial": len(completed) < len(plan["player_ids"])}


@task(execution_timeout=timedelta(minutes=15))
def publish_performances(capture: dict) -> int:
    if not capture["player_ids"]:
        raise AirflowSkipException("No captured player histories to publish for this slot.")
    try:
        connection = Connection.get("fpl_databricks")
    except AirflowNotFoundException as exc:
        raise AirflowSkipException("Configure fpl_databricks to enable cloud Silver.") from exc
    if not connection.extra_dejson.get("performance_job_id"):
        raise AirflowSkipException("Set performance_job_id in the fpl_databricks connection.")
    dag_run = get_current_context()["dag_run"]
    return publish_player_histories(capture, dag_run.run_id, connection)


@task(trigger_rule="all_done", execution_timeout=timedelta(minutes=5))
def record_coverage() -> str:
    context = get_current_context()
    task_instance = context["ti"]
    dag_run = context["dag_run"]
    states = task_instance.get_task_states(
        dag_id=dag_run.dag_id, run_ids=[dag_run.run_id],
        task_ids=["capture_roster", "plan_histories", "capture_histories", "publish_performances"],
    )[dag_run.run_id]
    plan = task_instance.xcom_pull(task_ids="plan_histories") or task_instance.xcom_pull(task_ids="capture_roster")
    if plan is None:
        plan = {"season": os.environ["FPL_SEASON"]}
        try:
            plan["slot"] = collection_slot(dag_run)
        except (TypeError, ValueError):
            # A manual run can fail because the requested slot cannot be parsed.
            pass
    report = save_coverage(
        bronze_client(), os.environ["FPL_S3_BUCKET"], dag_run.run_id, dag_run.run_after,
        plan, PLAYER_LIMIT, states, task_instance.xcom_pull(task_ids="publish_performances"),
    )
    try:
        connection = Connection.get("fpl_databricks")
    except AirflowNotFoundException:
        # The local report remains available when cloud publication is disabled.
        connection = None
    if connection is not None:
        mirror_coverage(report, connection)
    if report["status"] == "failed":
        # An all-done leaf must not turn an upstream failure into DAG success.
        raise AirflowFailException(f"Incomplete player history run. See {report['report_key']}.")
    return report["report_key"]


with DAG(
    dag_id="fpl_hourly_player_performances",
    description="Capture player histories and publish fixture-grain Silver to Databricks",
    schedule=CronTriggerTimetable("15 * * * *", timezone="UTC"),
    start_date=datetime(2026, 8, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["fpl", "silver"],
) as dag:
    roster = capture_roster()
    plan = plan_histories(roster)
    histories = capture_histories(plan)
    published = publish_performances(histories)
    published >> record_coverage()
