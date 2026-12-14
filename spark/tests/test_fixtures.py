import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.jobs.fixtures import merge_fixtures
from spark.session import local_spark
from spark.transformations.fixtures import fixture_rows, latest_fixtures

FIXTURE = {
    "id": 50,
    "event": 16,
    "team_h": 1,
    "team_a": 2,
    "kickoff_time": "2026-12-19T15:00:00Z",
    "started": False,
    "finished": False,
    "finished_provisional": False,
    "team_h_score": None,
    "team_a_score": None,
    "team_h_difficulty": 2,
    "team_a_difficulty": 4,
}


class TestFixtures(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_spark("fpl-fixture-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def snapshot(self, hour, fixtures, *, extracted_at=None, season="2026-27"):
        slot = datetime(2026, 12, 13, hour, tzinfo=UTC)
        return {
            "season": season,
            "slot": slot,
            "extracted_at": extracted_at or slot + timedelta(seconds=5),
            "bronze_key": f"fixtures/{season}/{hour}.json",
            "source_sha256": "test-sha256",
            "source_run_id": "test-run",
            "payload": json.dumps(fixtures),
        }

    def rows(self, *snapshots):
        return fixture_rows(self.spark.createDataFrame(list(snapshots), STAGED_SNAPSHOT_SCHEMA))

    def test_postponement_updates_fixture_and_survives_an_older_replay(self):
        original = latest_fixtures(self.rows(self.snapshot(16, [FIXTURE])))
        postponed = {**FIXTURE, "kickoff_time": None, "event": None}
        late_capture = self.snapshot(
            17, [postponed], extracted_at=datetime(2026, 12, 13, 18, 4, tzinfo=UTC)
        )
        other_season = self.snapshot(18, [FIXTURE], season="2027-28")
        finished = {
            **FIXTURE, "id": 51, "started": True, "finished": True,
            "team_h_score": 0, "team_a_score": 1,
        }
        fresh = latest_fixtures(
            self.rows(self.snapshot(18, [FIXTURE, finished]), late_capture, other_season)
        )

        with tempfile.TemporaryDirectory() as directory:
            table = Path(directory) / "fixtures"
            merge_fixtures(self.spark, original, table)
            merge_fixtures(self.spark, fresh, table)
            merge_fixtures(self.spark, original, table)
            rows = self.spark.read.format("delta").load(str(table)).collect()

        self.assertEqual(len(rows), 3)
        fixtures = {(row.season, row.fixture_id): row for row in rows}

        postponed_row = fixtures["2026-27", 50]
        self.assertEqual(postponed_row.status, "unscheduled")
        self.assertEqual(postponed_row.bronze_key, late_capture["bronze_key"])
        self.assertIsNone(postponed_row.kickoff_at)
        self.assertIsNone(postponed_row.gameweek_id)
        self.assertIsNone(postponed_row.home_score)

        finished_row = fixtures["2026-27", 51]
        self.assertEqual(finished_row.status, "finished")
        self.assertEqual(finished_row.home_score, 0)
        self.assertEqual(fixtures["2027-28", 50].status, "scheduled")

    def test_conflicting_fixture_rows_in_one_slot_fail_validation(self):
        snapshot = self.snapshot(16, [FIXTURE, {**FIXTURE, "team_a": 3}])
        with self.assertRaisesRegex(ValueError, "Conflicting rows"):
            latest_fixtures(self.rows(snapshot))

    def test_input_must_be_a_nonempty_array(self):
        for payload in ([], FIXTURE):
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(ValueError, "empty fixture arrays"):
                    latest_fixtures(self.rows(self.snapshot(16, payload)))
