import os
import subprocess
import unittest
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from fpl_hourly_ingestion import dag


class TestHourlyIngestion(unittest.TestCase):
    def test_tasks_have_independent_retries(self):
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(set(dag.task_ids), {
            "ingest_bootstrap", "ingest_fixtures", "publish_players", "publish_fixture_states",
        })
        for task_id in ("ingest_bootstrap", "ingest_fixtures"):
            task = dag.get_task(task_id)
            self.assertFalse(task.upstream_task_ids)
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.retry_delay, timedelta(minutes=2))
        self.assertEqual(dag.get_task("publish_players").upstream_task_ids, {"ingest_bootstrap"})
        self.assertEqual(dag.get_task("publish_fixture_states").upstream_task_ids, {"ingest_fixtures"})

    @patch.dict(os.environ, {"FPL_SEASON": "2026-27"})
    @patch("fpl_hourly_ingestion.subprocess.run")
    @patch("fpl_hourly_ingestion.get_current_context")
    def test_endpoint_retry_keeps_original_slot(self, context, run):
        dag_run = SimpleNamespace(
            run_after=datetime(2026, 12, 13, 18, 54, tzinfo=timezone(timedelta(hours=1))),
            run_id="manual__2026-12-13T17:54:00+00:00",
            conf={},
        )
        context.return_value = {"dag_run": dag_run}
        run.side_effect = [None, subprocess.CalledProcessError(1, ["fpl-ingest"]), None, None]

        bootstrap = dag.get_task("ingest_bootstrap").python_callable
        fixtures = dag.get_task("ingest_fixtures").python_callable
        capture = bootstrap("bootstrap")
        self.assertEqual(capture, {"season": "2026-27", "slot": "2026-12-13T17:00:00Z"})
        with self.assertRaises(subprocess.CalledProcessError):
            fixtures("fixtures")
        fixtures("fixtures")

        dag_run.run_after = datetime(2026, 12, 13, 18, tzinfo=UTC)
        dag_run.run_id = "scheduled__2026-12-13T18:00:00+00:00"
        bootstrap("bootstrap")

        commands = [call.args[0] for call in run.call_args_list]
        bootstrap_command, fixture_attempt, fixture_retry, next_bootstrap = commands
        self.assertEqual(fixture_attempt[1], "fixtures")
        self.assertEqual(fixture_attempt, fixture_retry)
        self.assertEqual(
            bootstrap_command,
            [
                "fpl-ingest", "bootstrap", "--season", "2026-27",
                "--slot", "2026-12-13T17:00:00Z",
                "--run-id", "manual__2026-12-13T17:54:00+00:00",
            ],
        )
        self.assertEqual(next_bootstrap[1], "bootstrap")
        self.assertEqual(next_bootstrap[5], "2026-12-13T18:00:00Z")
        self.assertTrue(all(call.kwargs == {"check": True} for call in run.call_args_list))


if __name__ == "__main__":
    unittest.main()
