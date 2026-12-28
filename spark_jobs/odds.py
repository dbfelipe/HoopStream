"""Prop odds: one JSON file per snapshot -> one row per line, with the Over and Under prices side by side."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.names import PLAYER_ALIASES, TEAM_ALIASES, name_key, with_aliases


def flatten_odds(snapshots: DataFrame) -> DataFrame:
    """Unpack events -> bookmakers -> markets -> outcomes, then pair each Over with its Under."""
    outcomes = (
        snapshots.select("pulled_at", "source_file", F.explode("event_odds").alias("e"))
        .select("*", F.explode("e.bookmakers").alias("b"))
        .select("*", F.explode("b.markets").alias("m"))
        .select("*", F.posexplode("m.outcomes").alias("position", "o"))
        .select(
            "pulled_at", "source_file", "position",
            F.col("e.id").alias("event_id"),
            F.to_timestamp("e.commence_time").alias("commence_time"),
            F.col("e.home_team").alias("home_team"),
            F.col("e.away_team").alias("away_team"),
            F.col("b.key").alias("bookmaker"),
            F.col("m.key").alias("market"),
            F.to_timestamp("m.last_update").alias("last_update"),
            F.col("o.description").alias("player_name_raw"),
            F.col("o.point").cast("decimal(4,1)").alias("line"),
            F.col("o.name").alias("bet_side"),
            F.col("o.price").alias("price"),
        )
    )
    # A sportsbook can list the same line twice. copy = 1 is the first listing, 2 the second.
    line = ["event_id", "pulled_at", "source_file", "bookmaker", "market", "player_name_raw", "line"]
    outcomes = outcomes.withColumn("copy", F.row_number().over(
        Window.partitionBy(*line, "bet_side").orderBy("position")))

    # GROUP BY the line with MAX(CASE WHEN ...) turns the two rows into one
    return outcomes.groupBy(*line, "copy").agg(
        F.max(F.when(F.col("bet_side") == "Over", F.col("price"))).alias("over_price"),
        F.max(F.when(F.col("bet_side") == "Under", F.col("price"))).alias("under_price"),
        F.max("last_update").alias("last_update"),
        F.max("commence_time").alias("commence_time"),
        F.max("home_team").alias("home_team"),
        F.max("away_team").alias("away_team"),
    ).withColumn("game_date", F.to_date(F.from_utc_timestamp("commence_time", "America/New_York")))


def add_nba_ids(odds: DataFrame, games: DataFrame, players: DataFrame) -> DataFrame:
    """Look up team ids by name in games, and player ids by name_key in players."""
    teams = (games.select(F.col("home_team_name").alias("name"), F.col("home_team_id").alias("id"))
             .union(games.select("away_team_name", "away_team_id")).distinct())
    for side in ("home", "away"):
        lookup = teams.select(F.col("name").alias("_name"), F.col("id").alias(f"{side}_team_id"))
        odds = odds.join(F.broadcast(lookup),
                         with_aliases(F.col(f"{side}_team"), TEAM_ALIASES) == F.col("_name"), "left").drop("_name")

    # Two players sharing a name_key would be a guess, so neither is used
    unique = players.groupBy("name_key").agg(F.count("*").alias("n"), F.max("player_id").alias("player_id")) \
        .where("n = 1").select(F.col("name_key").alias("_key"), "player_id")
    key = with_aliases(name_key(F.col("player_name_raw")), PLAYER_ALIASES)
    return odds.join(F.broadcast(unique), key == F.col("_key"), "left").drop("_key")
