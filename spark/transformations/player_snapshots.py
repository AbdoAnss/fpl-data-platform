"""Turn the bootstrap player array into rows with a well-defined grain."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.bronze_snapshots import LINEAGE_COLUMNS

SNAPSHOT_KEY = ("season", "slot", "player_id")

# Parse the fields we use as text, then cast each one to its Silver type.
BOOTSTRAP_SCHEMA = """
    elements ARRAY<STRUCT<
        id: STRING,
        web_name: STRING,
        team: STRING,
        now_cost: STRING,
        selected_by_percent: STRING,
        total_points: STRING,
        expected_goals: STRING
    >>
"""


def player_rows(snapshots: DataFrame) -> DataFrame:
    bootstrap = F.from_json("payload", BOOTSTRAP_SCHEMA)
    # Keep a row with a null player when elements is missing or empty.
    # That lets the validation step report the bad snapshot.
    players = snapshots.select(
        *LINEAGE_COLUMNS,
        F.explode_outer(bootstrap["elements"]).alias("player"),
    )
    price_in_tenths = F.col("player.now_cost").try_cast("int")
    price_in_millions = price_in_tenths.cast("decimal(10,0)") / 10
    expected_goals = F.col("player.expected_goals")

    return players.select(
        *LINEAGE_COLUMNS,
        F.col("player.id").try_cast("int").alias("player_id"),
        F.trim("player.web_name").alias("player_name"),
        F.col("player.team").try_cast("int").alias("team_id"),
        price_in_millions.try_cast("decimal(7,1)").alias("price"),
        F.col("player.selected_by_percent").try_cast("decimal(5,2)").alias("ownership_pct"),
        F.col("player.total_points").try_cast("int").alias("total_points"),
        F.trim(expected_goals).alias("_source_xg"),
        expected_goals.try_cast("decimal(8,2)").alias("expected_goals"),
        F.col("player").isNull().alias("_missing_player"),
    )


def validate_player_rows(rows: DataFrame) -> None:
    player_id = F.col("player_id")
    player_name = F.col("player_name")
    team_id = F.col("team_id")
    price = F.col("price")
    ownership = F.col("ownership_pct")
    expected_goals = F.col("expected_goals")
    invalid_xg = (expected_goals < 0) | (
        (F.col("_source_xg") != "") & expected_goals.isNull()
    )

    # try_cast converts malformed values to null. Required fields may never
    # be null. For xG, the raw value distinguishes malformed text from missing data.
    invalid_field = (
        F.when(F.col("slot").isNull(), "slot")
        .when(F.col("extracted_at").isNull(), "extracted_at")
        .when(F.col("_missing_player"), "empty elements or null player")
        .when(player_id.isNull() | (player_id <= 0), "player_id")
        .when(player_name.isNull() | (player_name == ""), "player_name")
        .when(team_id.isNull() | (team_id <= 0), "team_id")
        .when(price.isNull() | (price < 0), "price")
        .when(ownership.isNull() | ~ownership.between(0, 100), "ownership_pct")
        .when(F.col("total_points").isNull(), "total_points")
        .when(invalid_xg, "expected_goals")
    )
    invalid_rows = (
        rows.select("bronze_key", "player_id", invalid_field.alias("invalid_field"))
        .where("invalid_field IS NOT NULL")
        .limit(5)
        .collect()
    )
    if invalid_rows:
        raise ValueError(f"Invalid player rows: {invalid_rows}")


def deduplicate_snapshots(rows: DataFrame) -> DataFrame:
    # Remove equivalent rows first so a repeated player entry is harmless.
    # Two different rows for the same key would make the merge ambiguous.
    players = rows.drop("_source_xg", "_missing_player").dropDuplicates()
    conflicts = players.groupBy(*SNAPSHOT_KEY).count().where("count > 1").limit(5).collect()
    if conflicts:
        raise ValueError(f"Conflicting player rows for snapshot keys: {conflicts}")
    return players
