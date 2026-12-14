"""Query observed player price changes in the local Silver Delta table."""

import argparse
from pathlib import Path

from spark.jobs.player_snapshots import DEFAULT_TABLE
from spark.session import local_spark


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", default=DEFAULT_TABLE, type=Path)
    args = parser.parse_args()
    query = Path(__file__).resolve().parents[1] / "queries" / "player_price_changes.sql"
    spark = local_spark("fpl-query-player-snapshots")
    try:
        players = spark.read.format("delta").load(args.target.resolve().as_uri())
        print(f"Player snapshots in Silver: {players.count()}")
        players.createOrReplaceTempView("silver_player_snapshots")
        spark.sql(query.read_text(encoding="utf-8")).show(20, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
