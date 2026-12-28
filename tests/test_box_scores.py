"""Checks for flatten_box_scores. Run: python -m unittest tests.test_box_scores"""
from spark_jobs.box_scores import flatten_box_scores
from spark_jobs.bronze_to_silver import read_box_scores
from spark_jobs.common import conform
from tests.helpers import AWAY, GAME, HOME, SparkTest, box_file, player

HOME_PLAYERS = [
    player(1, "Jayson", "Tatum", "34:12", position="F", points=37, fieldGoalsMade=14, fieldGoalsAttempted=18,
           threePointersMade=8, threePointersAttempted=11, freeThrowsMade=1, freeThrowsAttempted=2,
           reboundsOffensive=1, reboundsDefensive=3, reboundsTotal=4, assists=10, steals=1, blocks=2, turnovers=3,
           foulsPersonal=5, plusMinusPoints=26.0),
    player(2, "Payton", "Pritchard", "25:60"),
    player(3, "Kristaps", "Porzingis", comment="DNP - Injury/Illness  "),
]
AWAY_PLAYERS = [player(4, "Jalen", "Brunson", "9:05", position="G", points=22, plusMinusPoints=-26.0)]


class FlattenBoxScores(SparkTest):
    def setUp(self):
        super().setUp()
        games = read_box_scores(self.silver, self.save("box", "one", box_file(HOME_PLAYERS, AWAY_PLAYERS)))
        self.out = conform(flatten_box_scores(games), "player_box_scores")
        self.rows = {r.player_id: r for r in self.out.collect()}

    def test_one_row_per_player(self):
        self.assertEqual(self.out.count(), 4)
        self.assertEqual(set(self.rows), {1, 2, 3, 4})
        self.assertEqual({r.game_id for r in self.rows.values()}, {GAME})
        self.assertEqual(self.rows[1].player_name, "Jayson Tatum")

    def test_teams(self):
        tatum, brunson = self.rows[1], self.rows[4]
        self.assertEqual((tatum.team_id, tatum.opponent_team_id, tatum.is_home), (HOME, AWAY, True))
        self.assertEqual((brunson.team_id, brunson.opponent_team_id, brunson.is_home), (AWAY, HOME, False))

    def test_starters_and_bench(self):
        self.assertEqual((self.rows[1].is_starter, self.rows[1].start_position), (True, "F"))
        self.assertEqual((self.rows[2].is_starter, self.rows[2].start_position), (False, None))

    def test_minutes_become_seconds(self):
        self.assertEqual(self.rows[1].seconds_played, 34 * 60 + 12)
        self.assertEqual(self.rows[2].seconds_played, 26 * 60)  # "25:60"
        self.assertEqual(self.rows[4].seconds_played, 9 * 60 + 5)

    def test_stats(self):
        names = ["points", "rebounds", "offensive_rebounds", "defensive_rebounds", "assists", "steals", "blocks",
                 "turnovers", "fouls", "fg_made", "fg_attempted", "fg3_made", "fg3_attempted", "ft_made",
                 "ft_attempted", "plus_minus"]
        self.assertEqual([self.rows[1][n] for n in names], [37, 4, 1, 3, 10, 1, 2, 3, 5, 14, 18, 8, 11, 1, 2, 26])

    def test_player_who_did_not_play(self):
        porzingis = self.rows[3]
        self.assertFalse(porzingis.did_play)
        self.assertEqual(porzingis.not_played_reason, "DNP - Injury/Illness")
        self.assertIsNone(porzingis.points)  # null, not 0
        self.assertIsNone(porzingis.seconds_played)
        self.assertIsNone(porzingis.plus_minus)

    def test_player_who_played_scoreless(self):
        pritchard = self.rows[2]
        self.assertTrue(pritchard.did_play)
        self.assertIsNone(pritchard.not_played_reason)
        self.assertEqual(pritchard.points, 0)  # a real 0 stays 0
