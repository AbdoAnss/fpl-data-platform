import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.jobs.player_snapshots import merge_snapshots
from spark.session import local_spark
from spark.transformations.player_snapshots import deduplicate_snapshots, player_rows, validate_player_rows

PLAYER = {
    "id": 355,
    "web_name": "Haaland",
    "team": 13,
    "now_cost": 142,
    "selected_by_percent": "60.3",
    "total_points": 133,
    "expected_goals": "12.42",
}


class TestPlayerSnapshots(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_spark("fpl-silver-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def snapshot(self, hour, players):
        slot = datetime(2026, 12, 13, hour, tzinfo=UTC)
        return {
            "season": "2026-27",
            "slot": slot,
            "extracted_at": slot + timedelta(seconds=12),
            "bronze_key": f"bootstrap/{hour}.json",
            "source_sha256": "test-sha256",
            "source_run_id": "test-run",
            "payload": json.dumps({"elements": players}),
        }

    def rows(self, *snapshots):
        return player_rows(self.spark.createDataFrame(list(snapshots), STAGED_SNAPSHOT_SCHEMA))

    def test_replay_upserts_one_row_per_player_and_slot(self):
        first_slot = self.snapshot(16, [PLAYER, PLAYER])
        second_slot = self.snapshot(17, [{**PLAYER, "now_cost": 143, "expected_goals": None}])
        rows = self.rows(first_slot, second_slot)
        validate_player_rows(rows)
        players = deduplicate_snapshots(rows)
        first, second = players.orderBy("slot").collect()
        self.assertEqual(first.price, Decimal("14.2"))
        self.assertEqual(first.ownership_pct, Decimal("60.30"))
        self.assertEqual(first.expected_goals, Decimal("12.42"))
        self.assertIsNone(second.expected_goals)
        self.assertEqual(first.bronze_key, "bootstrap/16.json")

        with tempfile.TemporaryDirectory() as directory:
            table = Path(directory) / "players"
            initial_load = players.where(F.col("slot") == F.lit(first_slot["slot"]))
            merge_snapshots(self.spark, initial_load, table)
            merge_snapshots(self.spark, players, table)
            merge_snapshots(self.spark, players, table)
            target = self.spark.read.format("delta").load(str(table))
            self.assertEqual(target.count(), 2)

            target.createOrReplaceTempView("silver_player_snapshots")
            query = Path(__file__).resolve().parents[1] / "queries" / "player_price_changes.sql"
            changes = self.spark.sql(query.read_text()).collect()
            self.assertEqual(len(changes), 1)
            self.assertEqual(changes[0].price_change, Decimal("0.1"))

            correction = players.where(F.col("slot") == F.lit(second_slot["slot"])).withColumn(
                "price", F.lit(Decimal("14.4")).cast("decimal(7,1)")
            )
            merge_snapshots(self.spark, correction, table)
            prices = self.spark.read.format("delta").load(str(table)).orderBy("slot").select("price").collect()
            self.assertEqual([row.price for row in prices], [Decimal("14.2"), Decimal("14.4")])

    def test_conflicting_rows_for_one_key_are_rejected(self):
        conflicting = self.rows(self.snapshot(16, [PLAYER, {**PLAYER, "now_cost": 143}]))
        with self.assertRaisesRegex(ValueError, "Conflicting player rows"):
            deduplicate_snapshots(conflicting)

    def test_malformed_required_fields_are_rejected(self):
        invalid = self.rows(self.snapshot(16, [{**PLAYER, "selected_by_percent": "invalid"}]))
        with self.assertRaisesRegex(ValueError, "ownership_pct"):
            validate_player_rows(invalid)

    def test_empty_snapshot_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "empty elements"):
            validate_player_rows(self.rows(self.snapshot(16, [])))
