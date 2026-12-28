"""Builds small fake bronze files, so tests don't need the real data."""
from __future__ import annotations

import json
import tempfile
import unittest
import warnings
from pathlib import Path

from spark_jobs.common import Silver, get_spark

HOME, AWAY = 1610612738, 1610612752  # BOS, NYK
GAME = "0022400001"


def player(pid, first, last, minutes="", position="", comment="", **stats):
    base = dict.fromkeys(
        ["fieldGoalsMade", "fieldGoalsAttempted", "threePointersMade", "threePointersAttempted", "freeThrowsMade",
         "freeThrowsAttempted", "reboundsOffensive", "reboundsDefensive", "reboundsTotal", "assists", "steals",
         "blocks", "turnovers", "foulsPersonal", "points"], 0)
    return {"personId": pid, "firstName": first, "familyName": last, "position": position, "comment": comment,
            "statistics": {"minutes": minutes, **base, "plusMinusPoints": 0.0, **stats}}


def game_file(payload, pulled_at="2026-12-22T20:00:00+00:00"):
    return {"_meta": {"season": "2024-25", "game_date": "2024-10-22", "game_type": "regular_season",
                      "pulled_at": pulled_at}, "payload": payload}


def box_file(home, away, **kw):
    return game_file({"boxScoreTraditional": {"gameId": GAME, "homeTeam": {"teamId": HOME, "players": home},
                                              "awayTeam": {"teamId": AWAY, "players": away}}}, **kw)


def action(n, home="", away="", **kw):
    return {"actionId": n, "actionNumber": n, "clock": "PT10M14.00S", "period": 1, "teamId": HOME, "personId": 1,
            "location": "h", "actionType": "Rebound", "subType": "", "description": "Tatum REBOUND",
            "scoreHome": home, "scoreAway": away, "isFieldGoal": 0, "shotResult": "", "shotValue": 0,
            "xLegacy": 0, "yLegacy": 0, "shotDistance": 0, **kw}


def pbp_file(actions, **kw):
    return game_file({"game": {"gameId": GAME, "actions": actions}}, **kw)


def schedule_file(rows):
    """rows: (game_id, team_id, abbreviation, name, matchup, points)"""
    headers = ["GAME_ID", "TEAM_ID", "TEAM_ABBREVIATION", "TEAM_NAME", "MATCHUP", "PTS", "GAME_DATE"]
    return {"_meta": {"params": {"season_nullable": "2024-25"}, "pulled_at": "2026-12-22T20:00:00+00:00"},
            "payload": {"resultSets": [{"headers": headers, "rowSet": [[*r, "2024-10-22"] for r in rows]}]}}


class SparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        warnings.simplefilter("ignore", ResourceWarning)  # noise from the Spark connection
        cls.spark = get_spark("tests")

    def setUp(self):
        warnings.simplefilter("ignore", ResourceWarning)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.lake = tmp.name
        self.silver = Silver(self.spark, self.lake)

    def save(self, folder, name, obj):
        path = Path(self.lake) / "bronze" / folder / f"{name}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(obj))
        return str(path)
