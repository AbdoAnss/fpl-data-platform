"""Read the team roster from Bronze bootstrap and keep the latest team names."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.bootstrap_reference_table import latest_bootstrap_rows
from spark.bronze_snapshots import LINEAGE_COLUMNS

BOOTSTRAP_TEAMS_SCHEMA = "teams ARRAY<STRUCT<id: INT, name: STRING, short_name: STRING>>"


def latest_teams(snapshots: DataFrame) -> DataFrame:
    teams = F.from_json("payload", BOOTSTRAP_TEAMS_SCHEMA, {"mode": "FAILFAST"})["teams"]
    rows = snapshots.select(*LINEAGE_COLUMNS, F.explode_outer(teams).alias("team")).select(
        *LINEAGE_COLUMNS,
        F.col("team.id").alias("team_id"),
        F.trim("team.name").alias("team_name"),
        F.trim("team.short_name").alias("team_short_name"),
    )

    invalid = rows.where("""
        team_id IS NULL OR team_id <= 0
        OR team_name IS NULL OR team_name = ''
        OR team_short_name IS NULL OR team_short_name = ''
    """).select("bronze_key", "team_id").limit(5).collect()
    if invalid:
        raise ValueError(f"Invalid bootstrap team rows or empty teams array: {invalid}")

    return latest_bootstrap_rows(rows, "team_id")
