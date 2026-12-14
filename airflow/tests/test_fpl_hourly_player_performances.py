import json
import unittest
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import quote

from airflow.sdk.exceptions import AirflowFailException
from botocore.exceptions import ClientError
from fpl_hourly_player_performances import PLAYER_LIMIT, dag
from infrastructure.ingest_player_histories import capture_selected_histories, plan_due_player_histories
from player_history_coverage import mirror_coverage, save_coverage


class TestHourlyPlayerPerformances(unittest.TestCase):
    def test_publish_waits_for_the_captured_batch(self):
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.timetable.expression, "15 * * * *")
        self.assertEqual(PLAYER_LIMIT, 80)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.get_task("plan_histories").upstream_task_ids, {"capture_roster"})
        self.assertEqual(dag.get_task("capture_histories").upstream_task_ids, {"plan_histories"})
        self.assertEqual(dag.get_task("publish_performances").upstream_task_ids, {"capture_histories"})
        audit = dag.get_task("record_coverage")
        self.assertEqual(audit.upstream_task_ids, {"publish_performances"})
        self.assertEqual(audit.trigger_rule, "all_done")

    @patch.dict("os.environ", {"FPL_SEASON": "2026-27"})
    @patch("fpl_hourly_player_performances.subprocess.run")
    @patch("fpl_hourly_player_performances.capture_selected_histories")
    @patch("fpl_hourly_player_performances.plan_due_player_histories")
    @patch("fpl_hourly_player_performances.get_current_context")
    def test_roster_slot_is_passed_to_every_history_attempt(self, context, plan, capture, run):
        dag_run = SimpleNamespace(
            run_after=datetime(2026, 12, 14, 6, 15, tzinfo=UTC),
            run_id="scheduled__hourly",
            conf={},
        )
        context.return_value = {"dag_run": dag_run}
        capture_roster = dag.get_task("capture_roster").python_callable
        capture_histories = dag.get_task("capture_histories").python_callable
        roster = capture_roster()
        self.assertEqual(roster, {"season": "2026-27", "slot": "2026-12-14T06:15:00Z"})
        run.assert_called_once_with([
            "fpl-ingest", "bootstrap", "--season", "2026-27",
            "--slot", roster["slot"], "--run-id", dag_run.run_id,
        ], check=True)
        plan.return_value = {**roster, "player_ids": [2, 7]}
        frozen = dag.get_task("plan_histories").python_callable(roster)
        plan.assert_called_once_with("2026-27", dag_run.run_after, 80)
        capture.side_effect = [RuntimeError("capture failed"), [2, 7]]
        with self.assertRaisesRegex(RuntimeError, "capture failed"):
            capture_histories(frozen)
        self.assertEqual(capture_histories(frozen), {**frozen, "partial": False})
        self.assertEqual(capture.call_args_list[0], capture.call_args_list[1])

    @patch.dict("os.environ", {"FPL_S3_BUCKET": "fpl-test"})
    @patch("infrastructure.ingest_player_histories.list_objects")
    @patch("infrastructure.ingest_player_histories.read_object")
    @patch("infrastructure.ingest_player_histories.bronze_client")
    def test_plan_prioritizes_missing_and_old_histories_then_reuses_the_frozen_plan(self, client, read, objects):
        slot = datetime(2026, 12, 14, 21, 15, tzinfo=UTC)
        read.side_effect = [
            ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject"),
            (json.dumps({"elements": [{"id": player} for player in (1, 2, 3, 4, 5)]}).encode(), {}),
        ]
        prefix = "bronze/player-history/season=2026-27/date=2026-12-13"
        objects.return_value = [
            {"Key": f"{prefix}/id={player_id}/00-00-00.json", "LastModified": slot - timedelta(hours=age)}
            for player_id, age in [(1, 25), (2, 30), (2, 5), (3, 28)]
        ]
        plan = plan_due_player_histories("2026-27", slot, 3)
        self.assertEqual(plan["player_ids"], [4, 5, 3])
        self.assertEqual(plan["never_captured_count"], 2)
        self.assertEqual(plan["due_count"], 4)
        self.assertEqual(plan["roster_count"], 5)
        upload = client.return_value.put_object.call_args.kwargs
        self.assertEqual(upload["IfNoneMatch"], "*")
        self.assertEqual(upload["Key"], plan["plan_key"])
        read.side_effect = None
        read.return_value = (upload["Body"], upload["Metadata"])
        self.assertEqual(plan_due_player_histories("2026-27", slot, 3), plan)
        objects.assert_called_once()
        client.return_value.put_object.assert_called_once()

    @patch("infrastructure.ingest_player_histories.time.sleep")
    @patch("infrastructure.ingest_player_histories.subprocess.run")
    def test_capture_continues_after_a_missing_history_but_stops_after_upstream_errors(self, run, sleep):
        plan = {"season": "2026-27", "slot": "2026-12-14T21:15:00Z", "player_ids": [2, 7, 11]}
        run.side_effect = [Mock(returncode=0), Mock(returncode=3), Mock(returncode=0)]
        self.assertEqual(capture_selected_histories(plan, executable="fpl-ingest", continue_on_missing=True), [2, 11])
        self.assertEqual(sleep.call_count, 2)
        run.reset_mock()
        run.side_effect = [Mock(returncode=1)]
        with self.assertRaises(RuntimeError):
            capture_selected_histories(plan, executable="fpl-ingest", continue_on_missing=True)
        run.assert_called_once()

    def test_coverage_accepts_an_empty_plan_and_a_final_batch_below_the_limit(self):
        client = Mock()
        plan = {"season": "2026-27", "slot": "2026-12-14T21:15:00Z", "player_ids": []}
        states = {"capture_histories": "success", "publish_performances": "skipped"}
        report = save_coverage(client, "fpl-test", "manual__empty", datetime.now(UTC), plan, 80, states, None)
        self.assertEqual(report["status"], "no_work")
        plan["player_ids"] = [1]
        states["publish_performances"] = "success"
        with patch("player_history_coverage.read_player_history", return_value=({}, [])):
            report = save_coverage(client, "fpl-test", "manual__last", datetime.now(UTC), plan, 80, states, 42)
        self.assertEqual(report["status"], "published")
        self.assertEqual(report["verified_count"], 1)

    @patch("player_history_coverage.read_player_history")
    def test_partial_coverage_keeps_empty_history_and_marks_missing_player(self, read):
        read.side_effect = [
            ({}, []),
            ({}, [{"minutes": 90}]),
            ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject"),
        ]
        client = Mock()
        plan = {"season": "2026-27", "slot": "2026-12-14T06:15:00Z", "player_ids": [2, 7, 11]}
        states = {"capture_histories": "failed", "publish_performances": "upstream_failed"}
        report = save_coverage(client, "fpl-test", "manual__coverage", datetime.now(UTC), plan, 3, states, None)

        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["verified_count"], 2)
        self.assertEqual(report["players_with_appearances"], 1)
        self.assertEqual([entry["player_id"] for entry in report["unverified"]], [11])
        self.assertEqual(client.put_object.call_args.kwargs["Key"], report["report_key"])

    @patch.dict("os.environ", {"FPL_S3_BUCKET": "fpl-test"})
    @patch("fpl_hourly_player_performances.mirror_coverage")
    @patch("fpl_hourly_player_performances.Connection.get")
    @patch("fpl_hourly_player_performances.bronze_client")
    @patch("fpl_hourly_player_performances.save_coverage", return_value={
        "status": "failed", "report_key": "audit/failure.json",
    })
    @patch("fpl_hourly_player_performances.get_current_context")
    def test_audit_reports_upstream_failure_without_marking_dag_success(self, context, save, client, connection, mirror):
        ti = Mock()
        ti.get_task_states.return_value = {"manual__coverage": {"capture_histories": "failed"}}
        ti.xcom_pull.side_effect = [{"season": "2026-27"}, None]
        dag_run = SimpleNamespace(
            dag_id=dag.dag_id, run_id="manual__coverage", run_after=datetime(2026, 12, 14, tzinfo=UTC),
        )
        context.return_value = {"ti": ti, "dag_run": dag_run}
        with self.assertRaisesRegex(AirflowFailException, "audit/failure.json"):
            dag.get_task("record_coverage").python_callable()
        save.assert_called_once()
        mirror.assert_called_once_with(save.return_value, connection.return_value)

    @patch("databricks_handoff.requests.Session")
    def test_cloud_mirror_updates_the_same_run_file_on_retry(self, sessions):
        client = sessions.return_value.__enter__.return_value
        connection = SimpleNamespace(
            host="https://workspace.example",
            password="test",
            extra_dejson={"volume": "/Volumes/catalog/schema/fpl_bronze_lab"},
        )
        key = "audit/player-history/season=2026-27/date=2026-12-14/manual__coverage.json"
        report = {"report_key": key, "status": "published"}
        mirror_coverage(report, connection)
        uploaded = client.put.call_args
        self.assertEqual(
            uploaded.args[0],
            f"https://workspace.example/api/2.0/fs/files/Volumes/catalog/schema/fpl_bronze_lab/{quote(key)}",
        )
        self.assertEqual(uploaded.kwargs["params"], {"overwrite": "true"})
        self.assertEqual(json.loads(uploaded.kwargs["data"]), report)
