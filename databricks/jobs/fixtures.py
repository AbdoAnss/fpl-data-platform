"""Validate a Bronze fixture batch and merge it into Databricks Silver."""

import argparse
import re
import sys

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--code-root", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", args.table):
        parser.error("--table must use catalog.schema.table with simple SQL identifiers")

    sys.path.insert(0, args.code_root)
    from spark.compare_rows import assert_same_rows
    from spark.fixture_table import load_fixtures, merge_fixture_rows

    spark = SparkSession.builder.getOrCreate()
    spark.sql("SET TIME ZONE 'UTC'")
    fixtures = load_fixtures(spark, f"{args.input_dir.rstrip('/')}/fixtures.jsonl")
    if spark.catalog.tableExists(args.table):
        merge_fixture_rows(spark, fixtures, args.table)
    else:
        fixtures.createTempView("verified_fixtures")
        try:
            spark.sql(f"CREATE TABLE {args.table} USING DELTA AS SELECT * FROM verified_fixtures")
        finally:
            spark.catalog.dropTempView("verified_fixtures")

    keys = ["season", "fixture_id"]
    incoming_keys = fixtures.select(*keys)
    published = spark.table(args.table).join(incoming_keys, keys, "left_semi")
    assert_same_rows(published.select(*keys), incoming_keys, args.table)
    print(f"Verified {incoming_keys.count()} published fixture keys in {args.table}.")


if __name__ == "__main__":
    main()
