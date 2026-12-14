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
from spark.bronze_snapshots import stage_snapshots
from spark.fixture_table import load_fixtures, merge_fixture_rows
from spark.session import local_spark

DEFAULT_TABLE = Path(".local/silver/silver_fixtures")


def merge_fixtures(spark: SparkSession, fixtures: DataFrame, target: Path) -> None:
    location = target.resolve().as_uri()
    if not DeltaTable.isDeltaTable(spark, location):
        fixtures.write.format("delta").mode("errorifexists").save(location)
        return

    merge_fixture_rows(spark, fixtures, f"delta.`{location}`")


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
            fixtures = load_fixtures(spark, str(staged)).persist()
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
