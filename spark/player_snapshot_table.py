"""Player snapshot logic shared by local Spark and Databricks."""

from pyspark.sql import DataFrame, SparkSession

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.transformations.player_snapshots import (
    deduplicate_snapshots,
    player_rows,
    validate_player_rows,
)


def load_player_snapshots(spark: SparkSession, input_path: str) -> DataFrame:
    snapshots = spark.read.schema(STAGED_SNAPSHOT_SCHEMA).option("mode", "FAILFAST").json(input_path)
    rows = player_rows(snapshots)
    validate_player_rows(rows)
    return deduplicate_snapshots(rows)


def merge_player_snapshots(spark: SparkSession, players: DataFrame, table_sql: str) -> None:
    players.createTempView("incoming_player_snapshots")
    try:
        # <=> treats two nulls as equal. The ON clause identifies the observation.
        spark.sql(f"""
            MERGE INTO {table_sql} AS target
            USING incoming_player_snapshots AS source
            ON target.season = source.season
               AND target.slot = source.slot
               AND target.player_id = source.player_id
            WHEN MATCHED AND NOT (
                target.player_name <=> source.player_name
                AND target.team_id <=> source.team_id
                AND target.price <=> source.price
                AND target.ownership_pct <=> source.ownership_pct
                AND target.total_points <=> source.total_points
                AND target.expected_goals <=> source.expected_goals
                AND target.extracted_at <=> source.extracted_at
                AND target.bronze_key <=> source.bronze_key
                AND target.source_sha256 <=> source.source_sha256
                AND target.source_run_id <=> source.source_run_id
            ) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView("incoming_player_snapshots")
