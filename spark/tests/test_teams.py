import json
import unittest
from datetime import UTC, datetime

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.session import local_spark
from spark.team_table import latest_teams


def snapshot(season, hour, teams):
    slot = datetime(2026, 12, 14, hour, tzinfo=UTC)
    return {
        "season": season,
        "slot": slot,
        "extracted_at": slot,
        "bronze_key": f"bootstrap/{season}/{hour}.json",
        "payload": json.dumps({"teams": teams}),
    }


class TestTeams(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_spark("fpl-team-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_latest_team_name_is_kept_separately_for_each_season(self):
        arsenal = {"id": 1, "name": "Arsenal", "short_name": "ARS"}
        rows = self.spark.createDataFrame([
            snapshot("2026-27", 14, [{**arsenal, "name": "Old name"}]),
            snapshot("2026-27", 15, [arsenal, arsenal]),
            snapshot("2027-28", 14, [{"id": 1, "name": "Other club", "short_name": "OTH"}]),
        ], STAGED_SNAPSHOT_SCHEMA)
        names = latest_teams(rows).select("season", "team_id", "team_name", "team_short_name").orderBy("season")
        self.assertEqual([tuple(row) for row in names.collect()], [
            ("2026-27", 1, "Arsenal", "ARS"),
            ("2027-28", 1, "Other club", "OTH"),
        ])

    def test_empty_team_roster_fails_validation(self):
        rows = self.spark.createDataFrame([snapshot("2026-27", 15, [])], STAGED_SNAPSHOT_SCHEMA)
        with self.assertRaisesRegex(ValueError, "empty teams array"):
            latest_teams(rows)
