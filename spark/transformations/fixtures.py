"""Select the latest observed state of each fixture."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark.bronze_snapshots import LINEAGE_COLUMNS

FIXTURE_SCHEMA = """
    ARRAY<STRUCT<
        id: INT,
        event: INT,
        team_h: INT,
        team_a: INT,
        kickoff_time: TIMESTAMP,
        started: BOOLEAN,
        finished: BOOLEAN,
        finished_provisional: BOOLEAN,
        team_h_score: INT,
        team_a_score: INT,
        team_h_difficulty: INT,
        team_a_difficulty: INT
    >>
"""


def fixture_rows(snapshots: DataFrame) -> DataFrame:
    # Keep an empty response visible to validation, just as with player snapshots.
    payload_is_array = F.col("payload").rlike(r"^\s*\[")
    fixtures = F.when(payload_is_array, F.from_json("payload", FIXTURE_SCHEMA, {"mode": "FAILFAST"}))
    rows = snapshots.select(*LINEAGE_COLUMNS, F.explode_outer(fixtures).alias("fixture"))
    status = (
        F.when(F.col("fixture.finished"), "finished")
        .when(F.col("fixture.finished_provisional"), "provisional_result")
        .when(F.col("fixture.started"), "in_progress")
        .when(F.col("fixture.kickoff_time").isNull(), "unscheduled")
        .otherwise("scheduled")
    )
    return rows.select(
        *LINEAGE_COLUMNS,
        F.col("fixture.id").alias("fixture_id"),
        F.col("fixture.event").alias("gameweek_id"),
        F.col("fixture.team_h").alias("home_team_id"),
        F.col("fixture.team_a").alias("away_team_id"),
        F.col("fixture.kickoff_time").alias("kickoff_at"),
        F.col("fixture.started").alias("started"),
        F.col("fixture.finished").alias("finished"),
        F.col("fixture.finished_provisional").alias("finished_provisional"),
        F.col("fixture.team_h_score").alias("home_score"),
        F.col("fixture.team_a_score").alias("away_score"),
        F.col("fixture.team_h_difficulty").alias("home_difficulty"),
        F.col("fixture.team_a_difficulty").alias("away_difficulty"),
        status.alias("status"),
    )


def latest_fixtures(rows: DataFrame) -> DataFrame:
    home = F.col("home_team_id")
    away = F.col("away_team_id")
    invalid = (
        rows.where(
            F.col("fixture_id").isNull()
            | (F.col("fixture_id") <= 0)
            | home.isNull()
            | (home <= 0)
            | away.isNull()
            | (away <= 0)
            | (home == away)
            | F.col("finished").isNull()
            | (F.col("home_score") < 0)
            | (F.col("away_score") < 0)
        )
        .select("bronze_key", "fixture_id")
        .limit(5)
        .collect()
    )
    if invalid:
        raise ValueError(f"Invalid fixture rows or empty fixture arrays: {invalid}")

    fixtures = rows.dropDuplicates()
    conflicts = (
        fixtures.groupBy("season", "slot", "fixture_id").count()
        .where("count > 1").limit(5).collect()
    )
    if conflicts:
        raise ValueError(f"Conflicting rows for the same fixture and slot: {conflicts}")

    # The slot breaks ties at Spark's timestamp precision.
    observation_order = Window.partitionBy("season", "fixture_id").orderBy(
        F.col("extracted_at").desc(), F.col("slot").desc()
    )
    return (
        fixtures.withColumn("observation_rank", F.row_number().over(observation_order))
        .where("observation_rank = 1")
        .drop("observation_rank")
    )
