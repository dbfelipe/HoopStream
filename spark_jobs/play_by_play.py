"""Play-by-play: one JSON file per game -> one row per event."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_jobs.common import blank_to_null

FIRST_TEAM_ID, LAST_TEAM_ID = 1610612737, 1610612766


def flatten_play_by_play(games: DataFrame) -> DataFrame:
    # explode turns the list of actions into rows, like CROSS APPLY OPENJSON in SQL Server
    events = games.select("game_id", "season", "game_type", "game_date", "pulled_at", "source_file",
                          F.explode("actions").alias("a"))

    clock = r"^PT(\d+)M([\d.]+)S$"  # PT10M14.00S = 10 minutes 14 seconds left
    minutes = blank_to_null(F.regexp_extract("a.clock", clock, 1)).cast("int")
    seconds = blank_to_null(F.regexp_extract("a.clock", clock, 2)).cast("double")
    is_shot = F.col("a.isFieldGoal") == 1

    return events.select(
        "game_id", "season", "game_type", "game_date", "pulled_at", "source_file",
        F.col("a.actionId").alias("action_id"),
        F.col("a.actionNumber").alias("action_number"),
        F.col("a.period").alias("period"),
        (minutes * 60 + seconds).alias("seconds_left_in_period"),
        # steals and blocks arrive with a blank type and only say what they are in the description
        F.coalesce(
            blank_to_null(F.col("a.actionType")),
            F.when(F.col("a.description").contains(" STEAL "), "Steal")
             .when(F.col("a.description").contains(" BLOCK "), "Block"),
        ).alias("event_type"),
        blank_to_null(F.col("a.subType")).alias("event_subtype"),
        blank_to_null(F.col("a.description")).alias("description"),
        F.when(F.col("a.teamId") != 0, F.col("a.teamId")).alias("team_id"),
        # team events, such as timeouts, carry the team's id here
        F.when((F.col("a.personId") != 0) & ~F.col("a.personId").between(FIRST_TEAM_ID, LAST_TEAM_ID),
               F.col("a.personId")).alias("person_id"),
        blank_to_null(F.col("a.location")).alias("side"),
        blank_to_null(F.col("a.scoreHome")).cast("int").alias("score_home"),
        blank_to_null(F.col("a.scoreAway")).cast("int").alias("score_away"),
        is_shot.alias("is_field_goal"),
        blank_to_null(F.col("a.shotResult")).alias("shot_result"),
        F.when(is_shot, F.col("a.shotValue")).alias("shot_value"),
        F.when(is_shot, F.col("a.xLegacy")).alias("shot_x"),
        F.when(is_shot, F.col("a.yLegacy")).alias("shot_y"),
        F.when(is_shot, F.col("a.shotDistance")).alias("shot_distance"),
    )


def add_final_score_check(events: DataFrame, games: DataFrame) -> DataFrame:
    """final_score_ok is false for a whole game when its events stop before the real final score."""
    last = events.where("score_home IS NOT NULL").groupBy("game_id").agg(
        F.max_by("score_home", "action_id").alias("_last_home"),
        F.max_by("score_away", "action_id").alias("_last_away"))
    check = last.join(games, "game_id").select(
        "game_id", F.expr("_last_home = home_points AND _last_away = away_points").alias("final_score_ok"))
    return events.join(F.broadcast(check), "game_id", "left")
