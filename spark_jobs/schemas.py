"""Column lists: what we expect in the bronze JSON, and what every silver table looks like.

Bronze schemas are written out instead of inferred. Inferring makes Spark read every file twice, and
a season where a field happens to be empty would silently get a different type.
"""

# ---------- bronze (only the fields silver uses) ----------

SCHEDULE_JSON = """
  _meta struct<params: struct<season_nullable: string>, pulled_at: string>,
  payload struct<resultSets: array<struct<headers: array<string>, rowSet: array<array<string>>>>>
"""

_GAME_META = "_meta struct<season: string, game_date: string, game_type: string, pulled_at: string>"

_PLAYER_STATS = """struct<
  minutes: string, points: int, reboundsTotal: int, reboundsOffensive: int, reboundsDefensive: int,
  assists: int, steals: int, blocks: int, turnovers: int, foulsPersonal: int,
  fieldGoalsMade: int, fieldGoalsAttempted: int, threePointersMade: int, threePointersAttempted: int,
  freeThrowsMade: int, freeThrowsAttempted: int, plusMinusPoints: double>"""

_TEAM = f"""struct<teamId: bigint, players: array<struct<
  personId: bigint, firstName: string, familyName: string, position: string, comment: string,
  statistics: {_PLAYER_STATS}>>>"""

BOX_SCORE_JSON = f"""
  {_GAME_META},
  payload struct<boxScoreTraditional: struct<gameId: string, homeTeam: {_TEAM}, awayTeam: {_TEAM}>>
"""

PLAY_BY_PLAY_JSON = f"""
  {_GAME_META},
  payload struct<game: struct<gameId: string, actions: array<struct<
    actionId: int, actionNumber: int, clock: string, period: int, teamId: bigint, personId: bigint,
    location: string, actionType: string, subType: string, description: string,
    scoreHome: string, scoreAway: string, isFieldGoal: int, shotResult: string, shotValue: int,
    xLegacy: int, yLegacy: int, shotDistance: int>>>>
"""

ODDS_JSON = """
  _meta struct<pulled_at: string>,
  payload struct<event_odds: array<struct<
    id: string, commence_time: string, home_team: string, away_team: string,
    bookmakers: array<struct<key: string, markets: array<struct<
      key: string, last_update: string,
      outcomes: array<struct<name: string, description: string, price: int, point: double>>>>>>>>>
"""

# ---------- silver ----------

_LINEAGE = "source_file string, pulled_at timestamp, loaded_at timestamp"

SILVER = {
    "games": f"""
        game_id string, season string, game_date date, game_type string,
        home_team_id bigint, home_team_abbr string, home_team_name string, home_points int,
        away_team_id bigint, away_team_abbr string, away_team_name string, away_points int,
        {_LINEAGE}""",
    "players": f"player_id bigint, full_name string, name_key string, {_LINEAGE}",
    "player_box_scores": f"""
        game_id string, player_id bigint, season string, game_type string, game_date date,
        team_id bigint, opponent_team_id bigint, is_home boolean, player_name string,
        start_position string, is_starter boolean, did_play boolean, not_played_reason string,
        seconds_played int, points int, rebounds int, offensive_rebounds int, defensive_rebounds int,
        assists int, steals int, blocks int, turnovers int, fouls int,
        fg_made int, fg_attempted int, fg3_made int, fg3_attempted int, ft_made int, ft_attempted int,
        plus_minus int, {_LINEAGE}""",
    "play_by_play": f"""
        game_id string, action_id int, action_number int, season string, game_type string, game_date date,
        period int, seconds_left_in_period double, event_type string, event_subtype string,
        description string, team_id bigint, person_id bigint, side string, score_home int, score_away int,
        is_field_goal boolean, shot_result string, shot_value int, shot_x int, shot_y int,
        shot_distance int, {_LINEAGE}""",
    "player_prop_odds": f"""
        event_id string, bookmaker string, market string, player_name_raw string, line decimal(4,1),
        over_price int, under_price int, player_id bigint, last_update timestamp, commence_time timestamp,
        game_date date, home_team_id bigint, away_team_id bigint, {_LINEAGE}""",
    "quarantine": """
        source_table string, source_file string, record_key string, reason string, raw_record string,
        pulled_at timestamp, loaded_at timestamp""",
}

KEYS = {
    "games": ["game_id"],
    "players": ["player_id"],
    "player_box_scores": ["game_id", "player_id"],
    "play_by_play": ["game_id", "action_id"],
    "player_prop_odds": ["event_id", "pulled_at", "bookmaker", "market", "player_name_raw", "line"],
    "quarantine": ["source_table", "source_file", "record_key", "reason"],
}

PARTITIONS = {"player_box_scores": "season", "play_by_play": "season"}
