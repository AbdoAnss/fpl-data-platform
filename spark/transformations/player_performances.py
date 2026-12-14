"""Turn element-summary history into one latest performance per player and fixture."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark.bronze_snapshots import LINEAGE_COLUMNS

PERFORMANCE_KEY = ("season", "player_id", "fixture_id")

HISTORY_SCHEMA = """
    history ARRAY<STRUCT<
        element: INT,
        fixture: INT,
        round: INT,
        opponent_team: INT,
        was_home: BOOLEAN,
        kickoff_time: TIMESTAMP,
        minutes: INT,
        goals_scored: INT,
        assists: INT,
        total_points: INT,
        expected_goals: STRING,
        expected_assists: STRING
    >>
"""


def performance_rows(snapshots: DataFrame) -> DataFrame:
    history = F.from_json("payload", HISTORY_SCHEMA, {"mode": "FAILFAST"})["history"]
    rows = snapshots.select(
        *LINEAGE_COLUMNS,
        "entity_id",
        (F.size(history) == 0).alias("_empty_history"),
        F.explode_outer(history).alias("match"),
    )
    return rows.select(
        *LINEAGE_COLUMNS,
        "entity_id",
        "_empty_history",
        F.col("match.element").alias("player_id"),
        F.col("match.fixture").alias("fixture_id"),
        F.col("match.round").alias("gameweek_id"),
        F.col("match.opponent_team").alias("opponent_team_id"),
        F.col("match.was_home").alias("was_home"),
        F.col("match.kickoff_time").alias("kickoff_at"),
        F.col("match.minutes").alias("minutes"),
        F.col("match.goals_scored").alias("goals_scored"),
        F.col("match.assists").alias("assists"),
        F.col("match.total_points").alias("total_points"),
        F.trim("match.expected_goals").alias("_source_xg"),
        F.trim("match.expected_assists").alias("_source_xa"),
        F.col("match.expected_goals").try_cast("decimal(8,2)").alias("expected_goals"),
        F.col("match.expected_assists").try_cast("decimal(8,2)").alias("expected_assists"),
    )


def latest_performances(rows: DataFrame) -> DataFrame:
    # An empty array can be valid for a player who has yet to be in a fixture.
    # Missing history and null array entries still reach validation.
    matches = rows.where("NOT coalesce(_empty_history, false)")
    player_id = F.col("player_id")
    xg = F.col("expected_goals")
    xa = F.col("expected_assists")
    invalid = (
        matches.where(
            player_id.isNull()
            | (player_id <= 0)
            | ~player_id.eqNullSafe(F.col("entity_id"))
            | F.col("fixture_id").isNull()
            | (F.col("fixture_id") <= 0)
            | F.col("gameweek_id").isNull()
            | (F.col("gameweek_id") <= 0)
            | F.col("opponent_team_id").isNull()
            | (F.col("opponent_team_id") <= 0)
            | F.col("was_home").isNull()
            | F.col("minutes").isNull()
            | (F.col("minutes") < 0)
            | F.col("goals_scored").isNull()
            | (F.col("goals_scored") < 0)
            | F.col("assists").isNull()
            | (F.col("assists") < 0)
            | F.col("total_points").isNull()
            | (xg < 0) | ((F.col("_source_xg") != "") & xg.isNull())
            | (xa < 0) | ((F.col("_source_xa") != "") & xa.isNull())
        )
        .select("bronze_key", "entity_id", "player_id", "fixture_id")
        .limit(5)
        .collect()
    )
    if invalid:
        raise ValueError(f"Invalid player-history rows: {invalid}")

    performances = matches.drop("entity_id", "_empty_history", "_source_xg", "_source_xa").dropDuplicates()
    conflicts = (
        performances.groupBy(*PERFORMANCE_KEY, "slot").count()
        .where("count > 1").limit(5).collect()
    )
    if conflicts:
        raise ValueError(f"Conflicting rows for the same player, fixture and slot: {conflicts}")

    observation_order = Window.partitionBy(*PERFORMANCE_KEY).orderBy(
        F.col("extracted_at").desc(), F.col("slot").desc()
    )
    return (
        performances.withColumn("observation_rank", F.row_number().over(observation_order))
        .where("observation_rank = 1").drop("observation_rank")
    )
