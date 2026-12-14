"""Keep the latest state of a season-scoped entity from bootstrap."""

import re

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark.compare_rows import assert_same_rows


def latest_bootstrap_rows(rows: DataFrame, id_column: str) -> DataFrame:
    rows = rows.dropDuplicates()
    key = ("season", id_column)
    conflicts = rows.groupBy(*key, "slot").count().where("count > 1").limit(5).collect()
    if conflicts:
        raise ValueError(f"Conflicting bootstrap rows for the same season, {id_column}, and slot: {conflicts}")

    observations = Window.partitionBy(*key).orderBy(F.col("extracted_at").desc(), F.col("slot").desc())
    return (
        rows.withColumn("observation_rank", F.row_number().over(observations))
        .where("observation_rank = 1")
        .drop("observation_rank")
    )


def publish_bootstrap_rows(spark: SparkSession, rows: DataFrame, table: str, id_column: str) -> int:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
        raise ValueError("Bootstrap table must use catalog.schema.table with simple SQL identifiers")

    rows.createTempView("incoming_bootstrap_reference")
    try:
        if spark.catalog.tableExists(table):
            spark.sql(f"""
                MERGE INTO {table} AS target
                USING incoming_bootstrap_reference AS source
                ON target.season = source.season AND target.{id_column} = source.{id_column}
                WHEN MATCHED AND (
                    source.extracted_at > target.extracted_at
                    OR (source.extracted_at = target.extracted_at AND source.slot > target.slot)
                ) THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        else:
            spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT * FROM incoming_bootstrap_reference")
    finally:
        spark.catalog.dropTempView("incoming_bootstrap_reference")

    key = ["season", id_column]
    incoming_keys = rows.select(*key)
    published_keys = spark.table(table).join(incoming_keys, key, "left_semi").select(*key)
    assert_same_rows(published_keys, incoming_keys, table)
    return incoming_keys.count()
