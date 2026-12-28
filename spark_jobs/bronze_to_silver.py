"""Bronze JSON -> clean, typed, deduplicated silver tables.

Every table goes through the same steps: read the JSON, flatten it to rows, keep the newest pull,
move rule-breaking rows to quarantine, MERGE the rest. Rerunning it doesn't change anything.

Usage:
    python -m spark_jobs.bronze_to_silver --season 2024-25
    python -m spark_jobs.bronze_to_silver --season 2024-25 --tables games play_by_play
"""
from __future__ import annotations

import argparse
import logging
import re
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs import schemas
from spark_jobs.box_scores import flatten_box_scores
from spark_jobs.common import Silver, get_spark, latest_per_key, split_valid
from spark_jobs.names import name_key
from spark_jobs.odds import add_nba_ids, flatten_odds
from spark_jobs.play_by_play import add_final_score_check, flatten_play_by_play

log = logging.getLogger("silver")

GAME_TYPES = {"002": "regular_season", "004": "playoffs", "005": "play_in", "006": "cup_final"}
NOT_LOADED = ["001", "003"]  # preseason, All-Star

GAME_RULES = {
    "missing_key": "game_id IS NOT NULL",
    "unknown_game_type": "game_type IS NOT NULL",
    "not_two_teams": "team_rows = 2 AND home_team_id IS NOT NULL AND away_team_id IS NOT NULL",
    "missing_date_or_points": "game_date IS NOT NULL AND home_points IS NOT NULL AND away_points IS NOT NULL",
}
BOX_SCORE_RULES = {
    "missing_key": "game_id IS NOT NULL AND player_id IS NOT NULL",
    "team_not_in_game": "team_in_game",
    "bad_minutes": "NOT did_play OR seconds_played >= 0",
    "points_dont_add_up": "NOT did_play OR points = 2 * fg_made + fg3_made + ft_made",
    "rebounds_dont_add_up": "NOT did_play OR rebounds = offensive_rebounds + defensive_rebounds",
    "made_more_than_attempted":
        "NOT did_play OR (fg_made <= fg_attempted AND fg3_made <= fg3_attempted AND ft_made <= ft_attempted)",
    "team_points_dont_match_schedule": "team_points_ok",
}
PLAY_BY_PLAY_RULES = {
    "missing_key": "game_id IS NOT NULL AND action_id IS NOT NULL",
    "bad_clock": "seconds_left_in_period IS NOT NULL",
    "final_score_doesnt_match": "final_score_ok",
}
ODDS_RULES = {
    "missing_key": "event_id IS NOT NULL AND bookmaker IS NOT NULL AND market IS NOT NULL "
                   "AND player_name_raw IS NOT NULL",
    "missing_over_or_under": "over_price IS NOT NULL AND under_price IS NOT NULL",
    "bad_line": "line > 0",
    "duplicate_line": "copy = 1",
    "unknown_team": "home_team_id IS NOT NULL AND away_team_id IS NOT NULL",
}


# ---------- read bronze ----------

def read_json(silver: Silver, table: str, path: str, schema: str) -> DataFrame:
    """One row per file. multiLine reads each file as one document, even if an editor reformatted it."""
    files = (silver.spark.read.schema(schema).option("multiLine", True).json(path)
             .withColumn("source_file", F.input_file_name())
             .withColumn("pulled_at", F.to_timestamp("_meta.pulled_at")))
    # A broken file would otherwise become a row of nulls and disappear when its lists are exploded
    unreadable = files.where("payload IS NULL OR pulled_at IS NULL").select(
        F.lit(table).alias("source_table"), "source_file", F.col("source_file").alias("record_key"),
        F.lit("unreadable_file").alias("reason"), F.lit(None).cast("string").alias("raw_record"), "pulled_at")
    silver.quarantine(unreadable)
    return files.where("payload IS NOT NULL AND pulled_at IS NOT NULL")


def read_game_files(silver: Silver, table: str, path: str, schema: str) -> DataFrame:
    return (read_json(silver, table, path, schema)
            .withColumn("season", F.col("_meta.season"))
            .withColumn("game_type", F.col("_meta.game_type"))
            .withColumn("game_date", F.to_date("_meta.game_date")))


def read_box_scores(silver: Silver, path: str) -> DataFrame:
    """One row per game: the newest file, with the home and away teams as nested columns."""
    files = read_game_files(silver, "player_box_scores", path, schemas.BOX_SCORE_JSON).select(
        F.col("payload.boxScoreTraditional.gameId").alias("game_id"),
        "season", "game_type", "game_date", "pulled_at", "source_file",
        F.col("payload.boxScoreTraditional.homeTeam").alias("home"),
        F.col("payload.boxScoreTraditional.awayTeam").alias("away"))
    return latest_per_key(files, ["game_id"])


def read_play_by_play(silver: Silver, path: str) -> DataFrame:
    files = read_game_files(silver, "play_by_play", path, schemas.PLAY_BY_PLAY_JSON).select(
        F.col("payload.game.gameId").alias("game_id"),
        "season", "game_type", "game_date", "pulled_at", "source_file",
        F.col("payload.game.actions").alias("actions"))
    return latest_per_key(files, ["game_id"])


# ---------- schedule -> games ----------

def flatten_schedule(files: DataFrame) -> DataFrame:
    """The schedule has one row per team per game. Fold the two team rows into one game row."""
    rows = (
        files.withColumn("season", F.col("_meta.params.season_nullable"))
        .withColumn("result", F.col("payload.resultSets")[0])
        .select("season", "pulled_at", "source_file", "result.headers", F.explode("result.rowSet").alias("values"))
        # headers and values are parallel lists; pair them up so columns can be read by name
        .withColumn("r", F.map_from_arrays("headers", "values"))
        .where(~F.substring(F.col("r")["GAME_ID"], 1, 3).isin(NOT_LOADED))
    )
    # "BOS vs. NYK" -> BOS is home; "NYK @ BOS" -> BOS is home. At neutral sites both rows use "@".
    matchup = F.col("r")["MATCHUP"]
    home_abbr = F.when(matchup.contains(" vs. "), F.split(matchup, r" vs\. ")[0]).otherwise(F.split(matchup, " @ ")[1])
    rows = rows.withColumn("is_home", F.col("r")["TEAM_ABBREVIATION"] == home_abbr)

    def pick(field: str, is_home: bool):
        return F.max(F.when(F.col("is_home") == is_home, F.col("r")[field]))

    sides = []
    for side, is_home in (("home", True), ("away", False)):
        sides += [
            pick("TEAM_ID", is_home).cast("bigint").alias(f"{side}_team_id"),
            pick("TEAM_ABBREVIATION", is_home).alias(f"{side}_team_abbr"),
            pick("TEAM_NAME", is_home).alias(f"{side}_team_name"),
            pick("PTS", is_home).cast("int").alias(f"{side}_points"),
        ]
    game_type = F.create_map(*[F.lit(x) for pair in GAME_TYPES.items() for x in pair])
    return (
        rows.groupBy(F.col("r")["GAME_ID"].alias("game_id"), "season", "pulled_at", "source_file")
        .agg(F.count("*").alias("team_rows"), F.to_date(F.max(F.col("r")["GAME_DATE"])).alias("game_date"), *sides)
        .withColumn("game_type", game_type[F.substring("game_id", 1, 3)])
    )


# ---------- build each table ----------

def build_games(silver: Silver, lake: str, season: str) -> None:
    files = read_json(silver, "games", f"{lake}/bronze/nba_api/schedule/season={season}/*.json", schemas.SCHEDULE_JSON)
    newest = files.orderBy(F.desc("pulled_at")).limit(1)
    good, bad = split_valid(flatten_schedule(newest), "games", GAME_RULES)
    silver.quarantine(bad)
    silver.merge("games", good)


def add_game_checks(rows: DataFrame, games: DataFrame) -> DataFrame:
    """Compare box score rows with games: did this team play, and do its players' points add up?"""
    teams = (games.select("game_id", F.col("home_team_id").alias("team_id"), F.col("home_points").alias("_pts"))
             .union(games.select("game_id", "away_team_id", "away_points")))
    team = Window.partitionBy("game_id", "team_id")
    return (rows.join(F.broadcast(teams), ["game_id", "team_id"], "left")
            .withColumn("team_in_game", F.col("_pts").isNotNull())
            .withColumn("team_points_ok", F.sum("points").over(team) == F.col("_pts"))
            .drop("_pts"))


def build_player_box_scores(silver: Silver, lake: str, season: str) -> None:
    files = read_box_scores(silver, f"{lake}/bronze/nba_api/boxscore/season={season}/*/*.json")
    rows = add_game_checks(flatten_box_scores(files), silver.read("games"))
    good, bad = split_valid(rows, "player_box_scores", BOX_SCORE_RULES)
    silver.quarantine(bad)
    silver.merge("player_box_scores", good, season=season, replace_games=True)


def build_players(silver: Silver, lake: str, season: str) -> None:
    """One row per player with the name from their latest game, across every season loaded so far."""
    latest_game = Window.partitionBy("player_id").orderBy(F.desc("game_date"), F.desc("game_id"))
    players = (silver.read("player_box_scores")
               .withColumn("_rn", F.row_number().over(latest_game)).where("_rn = 1")
               .select("player_id", F.col("player_name").alias("full_name"),
                       name_key(F.col("player_name")).alias("name_key"), "source_file", "pulled_at"))
    changed = "s.full_name <> t.full_name OR s.name_key <> t.name_key"
    silver.merge("players", players, when_matched=f"""WHEN MATCHED AND ({changed}) THEN UPDATE SET
        t.full_name = s.full_name, t.name_key = s.name_key, t.source_file = s.source_file,
        t.pulled_at = s.pulled_at, t.loaded_at = s.loaded_at""")


def build_play_by_play(silver: Silver, lake: str, season: str) -> None:
    files = read_play_by_play(silver, f"{lake}/bronze/nba_api/playbyplay/season={season}/*/*.json")
    rows = add_final_score_check(flatten_play_by_play(files), silver.read("games"))
    good, bad = split_valid(rows, "play_by_play", PLAY_BY_PLAY_RULES)
    silver.quarantine(bad)
    silver.merge("play_by_play", good, season=season, replace_games=True)


def build_player_prop_odds(silver: Silver, lake: str, season: str) -> None:
    """All snapshots so far, whatever --season says. Prices are history, so only a missing player_id is updated."""
    snapshots = read_json(silver, "player_prop_odds", f"{lake}/bronze/odds_api/player_props/*/*.json", schemas.ODDS_JSON) \
        .withColumn("event_odds", F.col("payload.event_odds"))
    rows = add_nba_ids(flatten_odds(snapshots), silver.read("games"), silver.read("players"))
    good, bad = split_valid(rows, "player_prop_odds", ODDS_RULES)
    silver.quarantine(bad)
    silver.merge("player_prop_odds", good, when_matched="""
        WHEN MATCHED AND t.player_id IS NULL AND s.player_id IS NOT NULL
        THEN UPDATE SET t.player_id = s.player_id, t.loaded_at = s.loaded_at""")
    unmatched = [r[0] for r in silver.read("player_prop_odds").where("player_id IS NULL")
                 .select("player_name_raw").distinct().orderBy("player_name_raw").collect()]
    if unmatched:
        log.warning("odds names with no NBA player: %s", ", ".join(unmatched))


# Order matters: later tables look things up in earlier ones.
BUILDERS = {
    "games": build_games,
    "player_box_scores": build_player_box_scores,
    "players": build_players,
    "play_by_play": build_play_by_play,
    "player_prop_odds": build_player_prop_odds,
}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--season", required=True, help="e.g. 2024-25")
    p.add_argument("--lake", default="data", help="folder or s3://bucket that holds bronze/ and silver/")
    p.add_argument("--tables", nargs="+", choices=list(BUILDERS), default=list(BUILDERS))
    args = p.parse_args()
    if not re.fullmatch(r"\d{4}-\d{2}", args.season):
        p.error("--season must look like 2024-25")

    on_s3 = args.lake.startswith("s3")
    lake = args.lake.rstrip("/") if on_s3 else str(Path(args.lake).resolve())  # Delta needs the full path
    spark = get_spark("bronze_to_silver", local=not on_s3)
    silver = Silver(spark, lake)
    for table, build in BUILDERS.items():
        if table in args.tables:
            log.info("building %s", table)
            build(silver, lake, args.season)
    spark.stop()


if __name__ == "__main__":
    main()
