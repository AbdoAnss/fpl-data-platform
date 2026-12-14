"""Hand committed Bronze objects to Databricks jobs."""

import hashlib
import json
import logging
import os
import time
from datetime import UTC, datetime
from urllib.parse import quote

import requests
from airflow.sdk.exceptions import AirflowFailException

from infrastructure.bronze import bronze_client, read_object
from spark.bronze_snapshots import snapshot_prefix, staging_record

log = logging.getLogger(__name__)


def read_slot_snapshot(capture: dict[str, str], endpoint: str) -> tuple[datetime, str, bytes]:
    season = capture["season"]
    slot = datetime.fromisoformat(capture["slot"]).astimezone(UTC)
    prefix = snapshot_prefix(endpoint, season, slot.date())
    key = prefix + slot.strftime("%H-%M-%S.json")

    raw, metadata = read_object(bronze_client(), os.environ["FPL_S3_BUCKET"], key)
    record = staging_record(key, raw, metadata, endpoint, prefix)
    payload = (json.dumps(record) + "\n").encode("utf-8")
    return slot, key, payload


def publish_bootstrap(capture: dict[str, str], airflow_run_id: str, connection) -> int:
    slot, key, payload = read_slot_snapshot(capture, "bootstrap-static")
    season = capture["season"]
    extra = connection.extra_dejson
    batch = f"hourly/{season}/{slot:%Y-%m-%d}/{slot:%H-%M-%S}"
    return submit_batch(
        connection, int(extra["job_id"]), batch, f"{batch}/bootstrap.jsonl", payload,
        f"{airflow_run_id}:{key}", job_parameters={"verify_reference": "false"},
    )


def publish_fixtures(capture: dict[str, str], airflow_run_id: str, connection) -> int:
    slot, key, payload = read_slot_snapshot(capture, "fixtures")
    season = capture["season"]
    batch = f"{season}/{slot:%Y-%m-%d}/{slot:%H-%M-%S}"
    return submit_batch(
        connection, int(connection.extra_dejson["fixture_job_id"]), batch,
        f"fixtures/{batch}/fixtures.jsonl", payload, f"{airflow_run_id}:{key}",
    )


def publish_player_histories(capture: dict, airflow_run_id: str, connection) -> int:
    season = capture["season"]
    slot = datetime.fromisoformat(capture["slot"]).astimezone(UTC)
    prefix = snapshot_prefix("player-history", season, slot.date())
    bucket = os.environ["FPL_S3_BUCKET"]
    s3 = bronze_client()
    records = []
    with_fixtures = 0
    for player_id in capture["player_ids"]:
        key = player_history_key(prefix, slot, player_id)
        record, history = read_player_history(s3, bucket, key, prefix)
        with_fixtures += bool(history)
        records.append(json.dumps(record) + "\n")

    log.info(
        "Player history coverage slot=%s requested=%d verified=%d with_fixture_rows=%d",
        capture["slot"], len(capture["player_ids"]), len(records), with_fixtures,
    )
    batch = f"daily/{season}/{slot:%Y-%m-%d}/{slot:%H-%M-%S}"
    return submit_batch(
        connection, int(connection.extra_dejson["performance_job_id"]), batch,
        f"performances/{batch}/player-history.jsonl", "".join(records).encode("utf-8"),
        f"{airflow_run_id}:{batch}", job_parameters={"verify_reference": "false"},
    )


def player_history_key(prefix: str, slot: datetime, player_id: int) -> str:
    return f"{prefix}id={player_id}/{slot:%H-%M-%S}.json"


def read_player_history(s3, bucket: str, key: str, prefix: str) -> tuple[dict, list]:
    raw, metadata = read_object(s3, bucket, key)
    record = staging_record(key, raw, metadata, "player-history", prefix)
    document = json.loads(raw)
    history = document.get("history") if isinstance(document, dict) else None
    if not isinstance(history, list):
        raise ValueError(f"Missing history array in {key}")
    return record, history


def submit_batch(
    connection, job_id: int, batch: str, volume_file: str, payload: bytes, submission_key: str,
    *, job_parameters: dict[str, str] | None = None,
) -> int:
    extra = connection.extra_dejson
    path = f"{extra['volume'].rstrip('/')}/{volume_file}"
    folder, filename = path.rsplit("/", 1)
    host = connection.host.rstrip("/")
    if not host.startswith("https://") or not connection.password:
        raise AirflowFailException("fpl_databricks needs a workspace HTTPS URL and a token")

    # The same task retry gets the same remote run. A new Airflow run can
    # deliberately submit the slot again to exercise the Silver merge.
    token = hashlib.sha256(f"{job_id}:{submission_key}".encode("utf-8")).hexdigest()

    with requests.Session() as client:
        client.headers["Authorization"] = f"Bearer {connection.password}"
        upload_once(client, host, folder, payload, filename=filename)
        response = client.post(
            f"{host}/api/2.2/jobs/run-now",
            json={
                "job_id": job_id,
                "idempotency_token": token,
                "job_parameters": {"batch": batch, **(job_parameters or {})},
            },
            timeout=30,
        )
        response.raise_for_status()
        run_id = response.json()["run_id"]
        log.info("Databricks run_id=%s for batch %s", run_id, batch)
        wait_for_run(client, host, run_id)
    return run_id


def upload_once(
    client: requests.Session, host: str, folder: str, payload: bytes, *, filename: str = "bootstrap.jsonl"
) -> None:
    response = client.put(f"{host}/api/2.0/fs/directories{quote(folder)}", timeout=30)
    response.raise_for_status()

    url = f"{host}/api/2.0/fs/files{quote(folder)}/{filename}"
    response = client.put(
        url, params={"overwrite": "false"}, data=payload,
        headers={"Content-Type": "application/octet-stream"}, timeout=30,
    )
    already_exists = response.status_code == 409 or (
        response.status_code == 400 and response.json().get("error_code") == "RESOURCE_ALREADY_EXISTS"
    )
    if already_exists:
        existing = client.get(url, timeout=30)
        existing.raise_for_status()
        if existing.content != payload:
            raise AirflowFailException(f"Databricks volume already contains different bytes at {folder}")
        return
    response.raise_for_status()


def wait_for_run(client: requests.Session, host: str, run_id: int) -> None:
    # Airflow bounds the wait with the task execution timeout.
    while True:
        response = client.get(f"{host}/api/2.2/jobs/runs/get", params={"run_id": run_id}, timeout=30)
        response.raise_for_status()
        state = response.json()["state"]
        if state.get("result_state") == "SUCCESS":
            return
        if state["life_cycle_state"] in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            result = state.get("result_state") or state["life_cycle_state"]
            raise AirflowFailException(f"Databricks run {run_id} ended with {result}. Inspect the run before resubmitting.")
        time.sleep(10)
