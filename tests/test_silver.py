"""Checks for everything except flatten_box_scores. Run: python -m unittest tests.test_silver"""
import datetime as dt
import json
from pathlib import Path

from pyspark.sql import functions as F

from spark_jobs import bronze_to_silver as job
from spark_jobs.common import Silver
from spark_jobs.names import name_key
from tests.helpers import AWAY, GAME, HOME, SparkTest, action, pbp_file, schedule_file

TWO_TEAMS = [(GAME, HOME, "BOS", "Boston Celtics", "BOS vs. NYK", 132),
             (GAME, AWAY, "NYK", "New York Knicks", "NYK @ BOS", 109)]


class SilverTest(SparkTest):
    def build_games(self, rows=TWO_TEAMS):
        self.save("nba_api/schedule/season=2024-25", "schedule_1", schedule_file(rows))
        job.build_games(self.silver, self.lake, "2024-25")

    def build_pbp(self, actions, name, **kw):
        self.save("nba_api/playbyplay/season=2024-25/game_date=2024-10-22", name, pbp_file(actions, **kw))
        job.build_play_by_play(self.silver, self.lake, "2024-25")

    def reasons(self):
        return [r.reason for r in self.silver.read("quarantine").orderBy("reason").collect()]

    def test_games(self):
        paris = "0022400621"  # neutral site: both rows say "@"
        self.build_games(TWO_TEAMS + [
            (paris, 1610612759, "SAS", "San Antonio Spurs", "SAS @ IND", 140),
            (paris, 1610612754, "IND", "Indiana Pacers", "SAS @ IND", 110),
            ("0012400001", HOME, "BOS", "Boston Celtics", "BOS vs. NYK", 1),       # preseason: skipped
            ("0022400999", HOME, "BOS", "Boston Celtics", "BOS vs. NYK", 100)])    # one team only: quarantined
        games = {g.game_id: g for g in self.silver.read("games").collect()}
        self.assertEqual(set(games), {GAME, paris})
        self.assertEqual((games[GAME].home_team_abbr, games[GAME].home_points, games[GAME].away_points),
                         ("BOS", 132, 109))
        self.assertEqual((games[paris].home_team_abbr, games[paris].home_points), ("IND", 110))
        self.assertEqual(self.reasons(), ["missing_date_or_points", "not_two_teams"])  # one row per reason

    def test_play_by_play_cleaning(self):
        self.build_games()
        self.build_pbp([
            action(1, actionType="", description="Tatum STEAL (1 STL)"),
            action(2, actionType="", description="Tatum BLOCK (1 BLK)", shotValue=2),
            action(3, home="132", away="109", actionType="Made Shot", isFieldGoal=1, shotResult="Made",
                   shotValue=3, xLegacy=-10, yLegacy=250, shotDistance=25),
            action(4, actionType="Timeout", personId=HOME)], "a")
        r = {x.action_id: x for x in self.silver.read("play_by_play").collect()}
        self.assertEqual([r[1].event_type, r[2].event_type], ["Steal", "Block"])
        self.assertIsNone(r[2].shot_value)
        self.assertIsNone(r[1].score_home)
        self.assertEqual((r[3].score_home, r[3].shot_x, r[3].shot_y, r[3].shot_value), (132, -10, 250, 3))
        self.assertEqual(r[3].seconds_left_in_period, 614.0)
        self.assertIsNone(r[4].person_id)

    def test_incomplete_play_by_play_is_quarantined(self):
        self.build_games()
        self.build_pbp([action(1, home="60", away="55"), action(2)], "a")
        self.assertEqual(self.silver.read("play_by_play").count(), 0)
        self.assertEqual(self.reasons(), ["final_score_doesnt_match"] * 2)
        job.build_play_by_play(self.silver, self.lake, "2024-25")
        self.assertEqual(len(self.reasons()), 2)  # a rerun doesn't add them again

    def test_reformatted_and_broken_files(self):
        self.build_games()
        self.build_pbp([action(1, home="132", away="109")], "a")
        folder = Path(self.lake) / "bronze/nba_api/playbyplay/season=2024-25/game_date=2024-10-22"
        (folder / "a.json").write_text(json.dumps(json.loads((folder / "a.json").read_text()), indent=2))
        (folder / "b.json").write_text('{"_meta": {"season": "2024-')  # cut off halfway
        self.silver = Silver(self.spark, f"{self.lake}/second")
        self.build_games()
        job.build_play_by_play(self.silver, self.lake, "2024-25")
        self.assertEqual(self.silver.read("play_by_play").count(), 1)
        self.assertEqual(self.reasons(), ["unreadable_file"])

    def test_rerun_and_newer_pull(self):
        self.build_games()
        final = action(3, home="132", away="109")
        self.build_pbp([action(1), action(2), final], "old", pulled_at="2026-12-22T20:00:00+00:00")
        before = self.silver.read("play_by_play").select("action_id", "loaded_at").collect()
        job.build_play_by_play(self.silver, self.lake, "2024-25")
        self.assertCountEqual(before, self.silver.read("play_by_play").select("action_id", "loaded_at").collect())

        # the newer pull corrects event 1, drops event 2 and adds event 4
        self.build_pbp([action(1, description="Corrected"), final, action(4)], "new",
                       pulled_at="2026-12-23T20:00:00+00:00")
        rows = {r.action_id: r.description for r in self.silver.read("play_by_play").collect()}
        self.assertEqual(set(rows), {1, 3, 4})
        self.assertEqual(rows[1], "Corrected")

    def save_odds(self, outcomes, home="Boston Celtics"):
        self.save("odds_api/player_props/pull_date=2024-10-22", "props_1", {
            "_meta": {"pulled_at": "2024-10-22T15:00:00+00:00"},
            "payload": {"event_odds": [{
                "id": "e1", "commence_time": "2024-10-23T00:10:00Z", "home_team": home,
                "away_team": "New York Knicks",
                "bookmakers": [{"key": "bovada", "markets": [{
                    "key": "player_points", "last_update": "2024-10-22T14:59:00Z",
                    "outcomes": [dict(zip(("name", "description", "price", "point"), o)) for o in outcomes]}]}]}]}})

    def add_player(self, pid, name):
        row = self.spark.range(1).select(
            F.lit(pid).alias("player_id"), F.lit(name).alias("full_name"), name_key(F.lit(name)).alias("name_key"),
            F.lit("test").alias("source_file"), F.current_timestamp().alias("pulled_at"))
        self.silver.merge("players", row)

    def test_odds(self):
        self.build_games()
        self.save_odds([("Over", "R.J. Barrett", -110, 20.5), ("Under", "R.J. Barrett", -120, 20.5),
                        ("Over", "R.J. Barrett", 185, 25.5), ("Under", "R.J. Barrett", -250, 25.5),
                        ("Over", "R.J. Barrett", 200, 25.5), ("Under", "R.J. Barrett", -275, 25.5),
                        ("Over", "Nobody", -110, 5.5)])
        run = lambda: job.build_player_prop_odds(self.silver, self.lake, "2024-25")
        run()
        rows = {float(r.line): r for r in self.silver.read("player_prop_odds").collect()}
        self.assertEqual((rows[20.5].over_price, rows[20.5].under_price), (-110, -120))
        self.assertEqual((rows[25.5].over_price, rows[25.5].under_price), (185, -250))  # first listing kept
        self.assertEqual(rows[20.5].game_date, dt.date(2024, 10, 22))  # 00:10 UTC is the evening before in the US
        self.assertEqual((rows[20.5].home_team_id, rows[20.5].player_id), (HOME, None))
        self.assertEqual(self.reasons(), ["duplicate_line", "missing_over_or_under"])

        self.add_player(1629628, "RJ Barrett")
        run()  # the player is known now, so the missing id is filled in
        ids = [r.player_id for r in self.silver.read("player_prop_odds").collect()]
        self.assertEqual(ids, [1629628, 1629628])

    def test_odds_unknown_team(self):
        self.build_games()
        self.save_odds([("Over", "A", -110, 5.5), ("Under", "A", -110, 5.5)], home="Seattle SuperSonics")
        job.build_player_prop_odds(self.silver, self.lake, "2024-25")
        self.assertEqual(self.reasons(), ["unknown_team"])

    def test_name_key(self):
        cases = {"Luka Dončić": "luka doncic", "R.J. Barrett": "rj barrett", "Wendell Carter Jr.": "wendell carter",
                 "Ernest Udeh, Jr.": "ernest udeh", "Shai Gilgeous-Alexander": "shai gilgeous alexander",
                 "Ronald Holland II": "ronald holland", "Dennis Schröder": "dennis schroder"}
        df = self.spark.createDataFrame([(k,) for k in cases], ["n"]).select("n", name_key(F.col("n")).alias("k"))
        self.assertEqual({r.n: r.k for r in df.collect()}, cases)
