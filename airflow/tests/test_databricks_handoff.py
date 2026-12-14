import hashlib
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests
from airflow.sdk.exceptions import AirflowFailException

from databricks_handoff import (
    AIRFLOW_USER_AGENT,
    POLL_INTERVAL_SECONDS,
    check_databricks_response,
    databricks_session,
    publish_bootstrap,
    publish_fixtures,
    publish_player_histories,
    upload_once,
    wait_for_run,
)


class TestDatabricksHandoff(unittest.TestCase):
    @patch.dict("os.environ", {"FPL_S3_BUCKET": "fpl-data"})
    @patch("databricks_handoff.requests.Session")
    @patch("databricks_handoff.read_object")
    @patch("databricks_handoff.bronze_client")
    def test_same_airflow_run_resubmits_the_exact_slot_with_same_token(self, s3, read, session):
        raw = b'{"elements":[]}'
        read.return_value = raw, {
            "source": "fpl",
            "endpoint": "bootstrap-static",
            "status": "success",
            "season": "2026-27",
            "slot": "2026-12-13T19:08:00Z",
            "extracted-at": "2026-12-13T19:08:02Z",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "run-id": "test",
        }
        http = session.return_value.__enter__.return_value
        http.put.return_value.status_code = 200
        http.post.return_value.json.return_value = {"run_id": 42}
        http.get.return_value.json.return_value = {"state": {"result_state": "SUCCESS"}}
        connection = SimpleNamespace(
            host="https://workspace.example", password="test",
            extra_dejson={"job_id": 17, "volume": "/Volumes/workspace/default/fpl_bronze_lab"},
        )
        capture = {"season": "2026-27", "slot": "2026-12-13T19:08:00Z"}
        for _ in range(2):
            self.assertEqual(publish_bootstrap(capture, "manual_run", connection), 42)

        read.assert_called_with(
            s3.return_value, "fpl-data",
            "bronze/bootstrap-static/season=2026-27/date=2026-12-13/19-08-00.json",
        )
        first, retry = [call.kwargs["json"] for call in http.post.call_args_list]
        self.assertEqual(first, retry)
        http.headers.__setitem__.assert_any_call("User-Agent", AIRFLOW_USER_AGENT)
        key = "bronze/bootstrap-static/season=2026-27/date=2026-12-13/19-08-00.json"
        self.assertEqual(first["idempotency_token"], hashlib.sha256(f"17:manual_run:{key}".encode()).hexdigest())
        self.assertEqual(first["job_parameters"], {
            "batch": "hourly/2026-27/2026-12-13/19-08-00",
            "verify_reference": "false",
        })

    def test_upload_retry_reuses_identical_bytes_and_refuses_replacement(self):
        client = Mock()
        client.put.return_value.status_code = 409
        client.get.return_value.content = b"original"

        upload_once(client, "https://workspace.example", "/Volumes/catalog/schema/bronze/hourly", b"original")
        with self.assertRaisesRegex(AirflowFailException, "different bytes"):
            upload_once(client, "https://workspace.example", "/Volumes/catalog/schema/bronze/hourly", b"changed")

    def test_authentication_errors_fail_without_a_retry(self):
        for status in (401, 403):
            with self.subTest(status=status):
                response = Mock(status_code=status)
                with self.assertRaisesRegex(AirflowFailException, f"HTTP {status}"):
                    check_databricks_response(response)
                response.raise_for_status.assert_not_called()

    def test_rate_limits_remain_retryable(self):
        response = Mock(status_code=429)
        response.raise_for_status.side_effect = requests.HTTPError("Too Many Requests")
        with self.assertRaises(requests.HTTPError):
            check_databricks_response(response)

    @patch("databricks_handoff.requests.Session")
    def test_oauth_connection_exchanges_client_secret_for_scoped_access_token(self, session):
        http = session.return_value.__enter__.return_value
        http.post.return_value = Mock(status_code=200, **{"json.return_value": {"access_token": "access-token"}})
        connection = SimpleNamespace(
            host="https://workspace.example/", login="client-id", password="client-secret",
            extra_dejson={"auth_type": "oauth-m2m"},
        )

        with databricks_session(connection) as (host, client):
            self.assertEqual(host, "https://workspace.example")
            self.assertIs(client, http)

        http.post.assert_called_once_with(
            "https://workspace.example/oidc/v1/token",
            auth=("client-id", "client-secret"),
            data={"grant_type": "client_credentials", "scope": "files jobs"},
            timeout=30,
            allow_redirects=False,
        )
        http.headers.__setitem__.assert_any_call("Authorization", "Bearer access-token")

    @patch("databricks_handoff.requests.Session")
    def test_oauth_rejection_stops_before_opening_the_api_session(self, session):
        http = session.return_value.__enter__.return_value
        http.post.return_value = Mock(status_code=400)
        connection = SimpleNamespace(
            host="https://workspace.example", login="client-id", password="client-secret",
            extra_dejson={"auth_type": "oauth-m2m"},
        )

        with self.assertRaisesRegex(AirflowFailException, "OAuth exchange"):
            with databricks_session(connection):
                self.fail("OAuth failure opened a Databricks API session")

    @patch("databricks_handoff.time.sleep")
    def test_run_status_polls_wait_between_requests(self, sleep):
        client = Mock()
        client.get.side_effect = [
            Mock(status_code=200, **{"json.return_value": {"state": {"life_cycle_state": "RUNNING"}}}),
            Mock(status_code=200, **{"json.return_value": {"state": {"result_state": "SUCCESS"}}}),
        ]
        wait_for_run(client, "https://workspace.example", 42)
        self.assertEqual(client.get.call_count, 2)
        sleep.assert_called_once_with(POLL_INTERVAL_SECONDS)

    @patch.dict("os.environ", {"FPL_S3_BUCKET": "fpl-data"})
    @patch("databricks_handoff.submit_batch", return_value=73)
    @patch("databricks_handoff.read_object")
    @patch("databricks_handoff.bronze_client")
    def test_fixture_handoff_uses_the_capture_slot_and_fixture_job(self, s3, read, submit):
        raw = b'[{"id":42}]'
        read.return_value = raw, {
            "source": "fpl",
            "endpoint": "fixtures",
            "status": "success",
            "season": "2026-27",
            "slot": "2026-12-14T15:00:00Z",
            "extracted-at": "2026-12-14T15:00:04Z",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "run-id": "test",
        }
        connection = SimpleNamespace(extra_dejson={"fixture_job_id": 42})
        capture = {"season": "2026-27", "slot": "2026-12-14T15:00:00Z"}
        self.assertEqual(publish_fixtures(capture, "test", connection), 73)

        key = "bronze/fixtures/season=2026-27/date=2026-12-14/15-00-00.json"
        read.assert_called_once_with(s3.return_value, "fpl-data", key)
        _, job, batch, path, payload, submit_key = submit.call_args.args
        self.assertEqual(job, 42)
        self.assertEqual(batch, "2026-27/2026-12-14/15-00-00")
        self.assertEqual(path, f"fixtures/{batch}/fixtures.jsonl")
        self.assertEqual(json.loads(payload)["bronze_key"], key)
        self.assertEqual(submit_key, f"test:{key}")

    @patch.dict("os.environ", {"FPL_S3_BUCKET": "fpl-data"})
    @patch("databricks_handoff.submit_batch", return_value=73)
    @patch("databricks_handoff.read_object")
    @patch("databricks_handoff.bronze_client")
    def test_performances_stage_only_the_requested_players_at_the_exact_slot(self, s3, read, submit):
        raw = b'{"history":[]}'
        metadata = {
            "source": "fpl",
            "endpoint": "player-history",
            "status": "success",
            "season": "2026-27",
            "slot": "2026-12-14T06:15:00Z",
            "extracted-at": "2026-12-14T06:15:04Z",
            "sha256": hashlib.sha256(raw).hexdigest(),
            "run-id": "test",
        }
        read.side_effect = [(raw, {**metadata, "entity-id": "2"}), (raw, {**metadata, "entity-id": "7"})]
        connection = SimpleNamespace(extra_dejson={"performance_job_id": 42})
        capture = {"season": "2026-27", "slot": metadata["slot"], "player_ids": [2, 7]}
        self.assertEqual(publish_player_histories(capture, "test", connection), 73)

        prefix = "bronze/player-history/season=2026-27/date=2026-12-14"
        self.assertEqual([call.args for call in read.call_args_list], [
            (s3.return_value, "fpl-data", f"{prefix}/id=2/06-15-00.json"),
            (s3.return_value, "fpl-data", f"{prefix}/id=7/06-15-00.json"),
        ])
        _, job, batch, path, payload, _ = submit.call_args.args
        self.assertEqual(job, 42)
        self.assertEqual(batch, "hourly/2026-27/2026-12-14/06-15-00")
        self.assertEqual(path, f"performances/{batch}/player-history.jsonl")
        self.assertEqual([json.loads(line)["entity_id"] for line in payload.splitlines()], [2, 7])

        submit.reset_mock()
        read.side_effect = [(raw, {**metadata, "entity-id": "2"}), FileNotFoundError("missing capture")]
        with self.assertRaisesRegex(FileNotFoundError, "missing capture"):
            publish_player_histories(capture, "test", connection)
        submit.assert_not_called()
