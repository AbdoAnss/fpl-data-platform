import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

from fpl_daily_player_performances import dag


class TestDailyPlayerPerformances(unittest.TestCase):
    def test_publish_waits_for_the_captured_batch(self):
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.get_task("capture_histories").upstream_task_ids, {"capture_roster"})
        self.assertEqual(dag.get_task("publish_performances").upstream_task_ids, {"capture_histories"})

    @patch.dict("os.environ", {"FPL_SEASON": "2026-27"})
    @patch("fpl_daily_player_performances.subprocess.run")
    @patch("fpl_daily_player_performances.capture_player_histories", return_value=[2, 7])
    @patch("fpl_daily_player_performances.get_current_context")
    def test_roster_slot_is_passed_to_every_history_attempt(self, context, capture, run):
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
        capture.side_effect = [RuntimeError("capture failed"), [2, 7]]
        with self.assertRaisesRegex(RuntimeError, "capture failed"):
            capture_histories(roster)
        self.assertEqual(capture_histories(roster), {**roster, "player_ids": [2, 7]})
        self.assertEqual(capture.call_args_list[0], capture.call_args_list[1])
