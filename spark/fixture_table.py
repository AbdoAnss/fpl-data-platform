"""Fixture reading and merge rules shared by local Spark and Databricks."""

from pyspark.sql import DataFrame, SparkSession

from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA
from spark.transformations.fixtures import fixture_rows, latest_fixtures


def load_fixtures(spark: SparkSession, input_path: str) -> DataFrame:
    snapshots = spark.read.schema(STAGED_SNAPSHOT_SCHEMA).option("mode", "FAILFAST").json(input_path)
    return latest_fixtures(fixture_rows(snapshots))


def merge_fixture_rows(spark: SparkSession, fixtures: DataFrame, table_sql: str) -> None:
    fixtures.createTempView("incoming_fixtures")
    try:
        # The input window might be older than what's already in the table.
        spark.sql(f"""
            MERGE INTO {table_sql} AS target
            USING incoming_fixtures AS source
            ON target.season = source.season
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
        spark.catalog.dropTempView("incoming_fixtures")
