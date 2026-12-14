import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.jobs.player_performances import merge_performances
from spark.session import local_spark
from spark.transformations.player_performances import latest_performances, performance_rows

MATCH = {
    "element": 12,
    "fixture": 81,
    "round": 7,
    "opponent_team": 2,
    "was_home": True,
    "kickoff_time": "2026-10-03T15:00:00Z",
    "minutes": 90,
    "goals_scored": 1,
    "assists": 0,
    "total_points": 8,
    "expected_goals": "0.42",
    "expected_assists": "0.20",
}


class TestPlayerPerformances(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_spark("fpl-performance-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def rows(self, hour, history, *, entity_id=12):
        slot = datetime(2026, 12, 14, hour, tzinfo=UTC)
        snapshot = {
            "season": "2026-27",
            "slot": slot,
            "extracted_at": slot + timedelta(seconds=2),
            "bronze_key": f"player-history/id={entity_id}/{hour}.json",
            "source_sha256": "test-sha",
            "source_run_id": "test-run",
            "payload": json.dumps({"history": history}),
            "entity_id": entity_id,
        }
        return performance_rows(self.spark.createDataFrame([snapshot], STAGED_SNAPSHOT_SCHEMA))

    def test_double_gameweek_preserves_both_fixtures_and_older_replay(self):
        second_match = {**MATCH, "fixture": 82, "goals_scored": 0, "expected_goals": "0.09"}
        original = latest_performances(self.rows(10, [MATCH, second_match]))
        corrected = latest_performances(self.rows(11, [{**MATCH, "total_points": 9}, second_match]))

        with tempfile.TemporaryDirectory() as directory:
            table = Path(directory) / "performances"
            merge_performances(self.spark, original, table)
            merge_performances(self.spark, corrected, table)
            merge_performances(self.spark, original, table)
            rows = self.spark.read.format("delta").load(str(table)).orderBy("fixture_id").collect()

        self.assertEqual([(row.fixture_id, row.gameweek_id) for row in rows], [(81, 7), (82, 7)])
        self.assertEqual(rows[0].total_points, 9)
        self.assertEqual(rows[1].expected_goals, Decimal("0.09"))

    def test_entity_mismatch_fails_but_empty_history_is_valid(self):
        with self.assertRaisesRegex(ValueError, "Invalid player-history rows"):
            latest_performances(self.rows(10, [MATCH], entity_id=13))
        self.assertEqual(latest_performances(self.rows(10, [])).count(), 0)
