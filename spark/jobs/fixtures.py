"""Load the latest states from a UTC day of Bronze fixture observations."""

import argparse
import json
import os
import re
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from infrastructure.bronze import bronze_client
from spark.bronze_snapshots import STAGED_SNAPSHOT_SCHEMA, stage_snapshots
from spark.session import local_spark
from spark.transformations.fixtures import fixture_rows, latest_fixtures

DEFAULT_TABLE = Path(".local/silver/silver_fixtures")


def merge_fixtures(spark: SparkSession, fixtures: DataFrame, target: Path) -> None:
    location = target.resolve().as_uri()
    if not DeltaTable.isDeltaTable(spark, location):
        fixtures.write.format("delta").mode("errorifexists").save(location)
        return

    fixtures.createTempView("incoming_fixtures")
    try:
        # The input window might be older than what's already in the table.
        spark.sql(f"""
            MERGE INTO delta.`{location}` AS target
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True, help="FPL season (YYYY-YY)")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="UTC partition (YYYY-MM-DD)")
    parser.add_argument("--target", type=Path, default=DEFAULT_TABLE, help="local Delta table path")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", args.season):
        parser.error("--season must use YYYY-YY")
    bucket = os.environ["FPL_S3_BUCKET"]

    with TemporaryDirectory(prefix="fpl-bronze-") as directory:
        staged = Path(directory) / "fixtures.jsonl"
        source_objects = stage_snapshots(
            bronze_client(), bucket, "fixtures", args.season, args.date, staged
        )
        spark = local_spark("fpl-silver-fixtures")
        try:
            snapshots = (
                spark.read.schema(STAGED_SNAPSHOT_SCHEMA)
                .option("mode", "FAILFAST")
                .json(str(staged))
            )
            fixtures = latest_fixtures(fixture_rows(snapshots)).persist()
            candidate_count = fixtures.count()
            merge_fixtures(spark, fixtures, args.target)
        finally:
            spark.stop()

    print(json.dumps({
        "table": "silver_fixtures",
        "target": str(args.target),
        "season": args.season,
        "date": args.date.isoformat(),
        "source_objects": source_objects,
        "fixture_candidates": candidate_count,
    }))


if __name__ == "__main__":
    main()
