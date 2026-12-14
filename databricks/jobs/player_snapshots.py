"""Publish player snapshots, with an optional local Silver comparison."""

import argparse
import re
import sys

from pyspark.sql import SparkSession


def run(spark: SparkSession, input_dir: str, table: str, verify_reference: bool) -> int:
    from spark.compare_rows import assert_same_rows
    from spark.player_snapshot_table import load_player_snapshots, merge_player_snapshots
    from spark.transformations.player_snapshots import SNAPSHOT_KEY

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
        raise ValueError("--table must use catalog.schema.table with simple SQL identifiers")

    spark.sql("SET TIME ZONE 'UTC'")
    players = load_player_snapshots(spark, f"{input_dir}/bootstrap.jsonl")
    expected = players
    if verify_reference:
        expected = spark.read.parquet(f"{input_dir}/reference.parquet")
        assert_same_rows(players, expected, "Databricks transformation")

    if spark.catalog.tableExists(table):
        merge_player_snapshots(spark, players, table)
    else:
        # CREATE TABLE fails if another writer has already created the table.
        players.createTempView("verified_player_snapshots")
        try:
            spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT * FROM verified_player_snapshots")
        finally:
            spark.catalog.dropTempView("verified_player_snapshots")

    # Existing batches can stay in the table. Compare the keys this run owns.
    keys = expected.select(*SNAPSHOT_KEY)
    published = spark.table(table).join(keys, list(SNAPSHOT_KEY), "left_semi")
    assert_same_rows(published, expected, table)
    return expected.count()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", required=True, help="Volume directory containing the two exports")
    parser.add_argument("--table", required=True, help="Unity Catalog name as catalog.schema.table")
    parser.add_argument("--code-root", required=True, help="Workspace directory containing the shared Spark code")
    parser.add_argument("--verify-reference", choices=("true", "false"), default="true")
    args = parser.parse_args()

    # Serverless script tasks execute in a kernel without a __file__ global.
    sys.path.insert(0, args.code_root)
    spark = SparkSession.builder.getOrCreate()
    verify_reference = args.verify_reference == "true"
    row_count = run(spark, args.input_dir.rstrip("/"), args.table, verify_reference)
    comparison = "local Silver" if verify_reference else "the transformed Bronze batch"
    print(f"Verified {row_count} player snapshots in {args.table} against {comparison}.")


if __name__ == "__main__":
    main()
