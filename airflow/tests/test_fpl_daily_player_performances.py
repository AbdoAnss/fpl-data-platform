import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

from airflow.sdk.exceptions import AirflowFailException
from botocore.exceptions import ClientError
from fpl_daily_player_performances import dag
from player_history_coverage import save_coverage


class TestDailyPlayerPerformances(unittest.TestCase):
    def test_publish_waits_for_the_captured_batch(self):
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.get_task("plan_histories").upstream_task_ids, {"capture_roster"})
        self.assertEqual(dag.get_task("capture_histories").upstream_task_ids, {"plan_histories"})
        self.assertEqual(dag.get_task("publish_performances").upstream_task_ids, {"capture_histories"})
        audit = dag.get_task("record_coverage")
        self.assertEqual(audit.upstream_task_ids, {"publish_performances"})
        self.assertEqual(audit.trigger_rule, "all_done")

    @patch.dict("os.environ", {"FPL_SEASON": "2026-27"})
    @patch("fpl_daily_player_performances.subprocess.run")
    @patch("fpl_daily_player_performances.capture_selected_histories")
    @patch("fpl_daily_player_performances.plan_player_histories")
    @patch("fpl_daily_player_performances.get_current_context")
    def test_roster_slot_is_passed_to_every_history_attempt(self, context, plan, capture, run):
        dag_run = SimpleNamespace(
            run_after=datetime(2026, 12, 14, 6, 15, tzinfo=UTC),
            run_id="scheduled__daily",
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
        plan.assert_called_once_with("2026-27", dag_run.run_after, 50)
        capture.side_effect = [RuntimeError("capture failed"), None]
        with self.assertRaisesRegex(RuntimeError, "capture failed"):
            capture_histories(frozen)
        self.assertEqual(capture_histories(frozen), frozen)
        self.assertEqual(capture.call_args_list[0], capture.call_args_list[1])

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
    @patch("fpl_daily_player_performances.bronze_client")
    @patch("fpl_daily_player_performances.save_coverage", return_value={
        "status": "failed", "report_key": "audit/failure.json",
    })
    @patch("fpl_daily_player_performances.get_current_context")
    def test_audit_reports_upstream_failure_without_marking_dag_success(self, context, save, client):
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
