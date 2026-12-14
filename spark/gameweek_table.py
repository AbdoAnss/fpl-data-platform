"""Read gameweek deadlines and status from the bootstrap events array."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.bootstrap_reference_table import latest_bootstrap_rows
from spark.bronze_snapshots import LINEAGE_COLUMNS

BOOTSTRAP_GAMEWEEKS_SCHEMA = """
    events ARRAY<STRUCT<
        id: INT, name: STRING, deadline_time: TIMESTAMP, finished: BOOLEAN, data_checked: BOOLEAN
    >>
"""


def latest_gameweeks(snapshots: DataFrame) -> DataFrame:
    events = F.from_json("payload", BOOTSTRAP_GAMEWEEKS_SCHEMA, {"mode": "FAILFAST"})["events"]
    rows = snapshots.select(*LINEAGE_COLUMNS, F.explode_outer(events).alias("event")).select(
        *LINEAGE_COLUMNS,
        F.col("event.id").alias("gameweek_id"),
        F.trim("event.name").alias("gameweek_name"),
        F.col("event.deadline_time").alias("deadline_at"),
        F.col("event.finished").alias("is_finished"),
        F.col("event.data_checked").alias("data_checked"),
    )
    invalid = rows.where("""
        gameweek_id IS NULL OR gameweek_id <= 0
        OR gameweek_name IS NULL OR gameweek_name = ''
        OR deadline_at IS NULL OR is_finished IS NULL OR data_checked IS NULL
    """).select("bronze_key", "gameweek_id").limit(5).collect()
    if invalid:
        raise ValueError(f"Invalid bootstrap gameweek rows or empty events array: {invalid}")

    return latest_bootstrap_rows(rows, "gameweek_id")
