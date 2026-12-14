"""Freeze one verified Bronze day and its local Silver result for comparison."""

import argparse
import os
import re
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from infrastructure.bronze import bronze_client
from spark.bronze_snapshots import stage_snapshots
from spark.player_performance_table import load_player_performances
from spark.player_snapshot_table import load_player_snapshots
from spark.session import local_spark


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--dataset", choices=("snapshots", "performances"), default="snapshots")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", args.season):
        parser.error("--season must use YYYY-YY")

    if args.dataset == "performances":
        endpoint, filename, load_rows = "player-history", "player-history.jsonl", load_player_performances
    else:
        endpoint, filename, load_rows = "bootstrap-static", "bootstrap.jsonl", load_player_snapshots

    output = args.output.resolve()
    if output.exists():
        parser.error(f"{output} already exists. Reuse it or choose a new output directory.")
    output.parent.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(prefix="fpl-export-", dir=output.parent) as directory:
        work = Path(directory)
        batch = work / "batch"
        batch.mkdir()
        bronze = batch / filename
        source_objects = stage_snapshots(
            bronze_client(), os.environ["FPL_S3_BUCKET"],
            endpoint, args.season, args.date, bronze,
        )

        spark = local_spark("fpl-databricks-reference")
        try:
            rows = load_rows(spark, str(bronze)).persist()
            row_count = rows.count()
            parquet = work / "parquet"
            rows.coalesce(1).write.parquet(str(parquet))
            part, = parquet.glob("part-*.parquet")
            part.rename(batch / "reference.parquet")
        finally:
            spark.stop()

        batch.rename(output)

    print(f"Exported {source_objects} Bronze objects and {row_count} local Silver rows to {output}")


if __name__ == "__main__":
    main()
