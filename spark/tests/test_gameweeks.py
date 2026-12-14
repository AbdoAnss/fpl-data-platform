import json
import unittest
from datetime import UTC, datetime

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.gameweek_table import latest_gameweeks
from spark.session import local_spark


class TestGameweeks(unittest.TestCase):
    def test_keep_the_newer_deadline_and_completion_status(self):
        gameweek = {
            "id": 15,
            "name": "Gameweek 15",
            "deadline_time": "2026-12-12T13:30:00Z",
            "finished": False,
            "data_checked": False,
        }
        observations = []
        for hour, event in (
            (14, gameweek),
            (15, {**gameweek, "deadline_time": "2026-12-12T14:00:00Z", "finished": True}),
        ):
            slot = datetime(2026, 12, 14, hour, tzinfo=UTC)
            observations.append({
                "season": "2026-27",
                "slot": slot,
                "extracted_at": slot,
                "bronze_key": f"bootstrap/{hour}.json",
                "payload": json.dumps({"events": [event]}),
            })

        spark = local_spark("fpl-gameweek-tests")
        try:
            snapshots = spark.createDataFrame(observations, STAGED_SNAPSHOT_SCHEMA)
            rows = latest_gameweeks(snapshots).selectExpr(
                "gameweek_id", "is_finished", "data_checked", "cast(deadline_at as string) as deadline",
            ).collect()
        finally:
            spark.stop()
        self.assertEqual([tuple(row) for row in rows], [(15, True, False, "2026-12-12 14:00:00")])
