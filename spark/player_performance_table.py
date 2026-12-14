"""Read a staged performance batch and merge it into any Delta target."""

from pyspark.sql import DataFrame, SparkSession

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.transformations.player_performances import latest_performances, performance_rows


def load_player_performances(spark: SparkSession, input_path: str) -> DataFrame:
    snapshots = spark.read.schema(STAGED_SNAPSHOT_SCHEMA).option("mode", "FAILFAST").json(input_path)
    return latest_performances(performance_rows(snapshots))


def merge_player_performances(spark: SparkSession, performances: DataFrame, table_sql: str) -> None:
    performances.createTempView("incoming_performances")
    try:
        # The input window might be older than what's already in the table.
        spark.sql(f"""
            MERGE INTO {table_sql} AS target
            USING incoming_performances AS source
            ON target.season = source.season
               AND target.player_id = source.player_id
               AND target.fixture_id = source.fixture_id
            WHEN MATCHED AND (
                source.extracted_at > target.extracted_at
                OR (
                    source.extracted_at = target.extracted_at
                    AND source.slot > target.slot
                )
            ) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView("incoming_performances")
