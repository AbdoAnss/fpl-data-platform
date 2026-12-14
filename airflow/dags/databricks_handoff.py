"""Hand committed Bronze objects to Databricks jobs."""

import hashlib
import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from urllib.parse import quote

import requests
from airflow.sdk.exceptions import AirflowFailException

from infrastructure.bronze import bronze_client, read_object
from spark.bronze_snapshots import snapshot_prefix, staging_record

log = logging.getLogger(__name__)
AIRFLOW_USER_AGENT = "fpl-data-platform-airflow/1.0"
POLL_INTERVAL_SECONDS = 20


@contextmanager
def databricks_session(connection):
    host = connection.host.rstrip("/")
    if not host.startswith("https://") or not connection.password:
        raise AirflowFailException("fpl_databricks needs a workspace HTTPS URL and a credential.")
    with requests.Session() as client:
        client.headers["User-Agent"] = AIRFLOW_USER_AGENT
        if connection.extra_dejson.get("auth_type") == "oauth-m2m":
            if not connection.login:
                raise AirflowFailException("fpl_databricks needs the OAuth client ID in Login.")
            response = client.post(
                f"{host}/oidc/v1/token",
                auth=(connection.login, connection.password),
                data={"grant_type": "client_credentials", "scope": "files jobs"},
                timeout=30,
                allow_redirects=False,
            )
            # OAuth endpoints can return 400 for permanent credential or scope errors.
            if response.status_code == 400 or 300 <= response.status_code < 400:
                raise AirflowFailException(
                    f"Databricks rejected the fpl_databricks OAuth exchange (HTTP {response.status_code}). "
                    "Check the workspace URL, client secret, and OAuth scopes."
                )
            check_databricks_response(response)
            access_token = response.json()["access_token"]
        else:
            access_token = connection.password
        client.headers["Authorization"] = f"Bearer {access_token}"
        yield host, client


def check_databricks_response(response: requests.Response) -> None:
    if response.status_code in {401, 403}:
        # Job and Files API retries cannot repair a revoked, restricted, or expired credential.
        raise AirflowFailException(
            f"Databricks rejected the fpl_databricks credential (HTTP {response.status_code}). "
            "Check its expiry, scopes, and workspace permissions."
        )
    response.raise_for_status()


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
    batch = f"hourly/{season}/{slot:%Y-%m-%d}/{slot:%H-%M-%S}"
    if capture.get("partial"):
        # Keep partial and complete replays in separate immutable files.
        subset = ",".join(str(player_id) for player_id in capture["player_ids"])
        batch += "-partial-" + hashlib.sha256(subset.encode()).hexdigest()[:12]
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
    # The same task retry gets the same remote run. A new Airflow run can
    # deliberately submit the slot again to exercise the Silver merge.
    token = hashlib.sha256(f"{job_id}:{submission_key}".encode("utf-8")).hexdigest()

    with databricks_session(connection) as (host, client):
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
        check_databricks_response(response)
        run_id = response.json()["run_id"]
        log.info("Databricks run_id=%s for batch %s", run_id, batch)
        wait_for_run(client, host, run_id)
    return run_id


def upload_once(
    client: requests.Session, host: str, folder: str, payload: bytes, *, filename: str = "bootstrap.jsonl"
) -> None:
    response = client.put(f"{host}/api/2.0/fs/directories{quote(folder)}", timeout=30)
    check_databricks_response(response)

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
        check_databricks_response(existing)
        if existing.content != payload:
            raise AirflowFailException(f"Databricks volume already contains different bytes at {folder}")
        return
    check_databricks_response(response)


def wait_for_run(client: requests.Session, host: str, run_id: int) -> None:
    # Airflow bounds the wait with the task execution timeout.
    while True:
        response = client.get(f"{host}/api/2.2/jobs/runs/get", params={"run_id": run_id}, timeout=30)
        check_databricks_response(response)
        state = response.json()["state"]
        if state.get("result_state") == "SUCCESS":
            return
        if state["life_cycle_state"] in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            result = state.get("result_state") or state["life_cycle_state"]
            raise AirflowFailException(f"Databricks run {run_id} ended with {result}. Inspect the run before resubmitting.")
        time.sleep(POLL_INTERVAL_SECONDS)
