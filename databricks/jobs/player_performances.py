"""Validate a Bronze performance batch and merge it into Databricks Silver."""

import argparse
import re
import sys

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", required=True, help="Volume directory with the Bronze and reference files")
    parser.add_argument("--table", required=True, help="Unity Catalog name as catalog.schema.table")
    parser.add_argument("--code-root", required=True, help="Workspace directory with the shared Spark code")
    parser.add_argument("--verify-reference", choices=("true", "false"), default="true")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", args.table):
        parser.error("--table must use catalog.schema.table with simple SQL identifiers")

    sys.path.insert(0, args.code_root)
    from spark.compare_rows import assert_same_rows
    from spark.player_performance_table import load_player_performances, merge_player_performances
    from spark.transformations.player_performances import PERFORMANCE_KEY

    spark = SparkSession.builder.getOrCreate()
    spark.sql("SET TIME ZONE 'UTC'")
    input_dir = args.input_dir.rstrip("/")
    incoming = load_player_performances(spark, f"{input_dir}/player-history.jsonl")
    if args.verify_reference == "true":
        reference = spark.read.parquet(f"{input_dir}/reference.parquet")
        assert_same_rows(incoming, reference, "Databricks performance transformation")

    if spark.catalog.tableExists(args.table):
        merge_player_performances(spark, incoming, args.table)
    else:
        incoming.createTempView("verified_player_performances")
        try:
            spark.sql(f"CREATE TABLE {args.table} USING DELTA AS SELECT * FROM verified_player_performances")
        finally:
            spark.catalog.dropTempView("verified_player_performances")

    # A replay can legitimately leave newer values in Silver. Verify that each
    # key from this batch has exactly one published row.
    keys = list(PERFORMANCE_KEY)
    incoming_keys = incoming.select(*keys)
    published = spark.table(args.table).join(incoming_keys, keys, "left_semi")
    assert_same_rows(published.select(*keys), incoming_keys, args.table)
    print(f"Verified {incoming_keys.count()} published performance keys in {args.table}.")


if __name__ == "__main__":
    main()
