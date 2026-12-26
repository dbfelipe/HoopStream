"""Resumable nba_api ingestion for one season -> bronze JSON.

Steps:
  1. Schedule: one LeagueGameFinder call for the season (reused on later runs unless
     --refresh-schedule). Kept: regular season (002), playoffs (004), play-in (005),
     NBA Cup final (006, labeled cup_final; the league leaves it out of regular season stats).
  2. Per game, newest first: PlayByPlayV3 and BoxScoreTraditionalV3, one file per call:
       data/bronze/nba_api/<endpoint>/season=<season>/game_date=<date>/<game_id>_<pulled_at>.json
  3. Each finished (endpoint, game_id) is appended to data/ops/checkpoints/backfill_completed.jsonl
     after its file is written, so a rerun skips it. Ctrl+C or a crash loses at most the call in flight.

Must run from a residential IP: stats.nba.com blocks most cloud IPs.

Usage:
    python -m ingestion.nba_backfill --season 2024-25
    python -m ingestion.nba_backfill --season 2024-25 --limit 5   # smoke test
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
from dataclasses import dataclass
from json import JSONDecodeError
from pathlib import Path
from typing import Any, Callable

import requests
from nba_api.stats.endpoints import boxscoretraditionalv3, leaguegamefinder, playbyplayv3

from ingestion.common import BRONZE_DIR, OPS_DIR, append_jsonl, audit, bronze_record, setup_logging, ts_compact, utc_now, write_json_atomic

log = logging.getLogger("nba_backfill")

SOURCE = "nba_api"
GAME_TYPES = {"002": "regular_season", "004": "playoffs", "005": "play_in", "006": "cup_final"}
RETRY_DELAYS = [2, 4, 8]
PAUSE_RANGE = (0.8, 1.6)  # seconds between calls, keeps us at roughly one request per 1.5-2.5 s
CHECKPOINT_PATH = OPS_DIR / "checkpoints" / "backfill_completed.jsonl"


class EmptyPayload(Exception):
    """API answered 200 but without the data a completed game must have; treated as retryable."""


def _check_pbp(payload: dict) -> int:
    actions = payload.get("game", {}).get("actions") or []
    if not actions:
        raise EmptyPayload("no play-by-play actions")
    return len(actions)


def _check_box(payload: dict) -> int:
    box = payload.get("boxScoreTraditional") or {}
    players = [p for side in ("homeTeam", "awayTeam") for p in (box.get(side) or {}).get("players", [])]
    if not players:
        raise EmptyPayload("no players in box score")
    return len(players)


@dataclass(frozen=True)
class Endpoint:
    name: str
    cls: type
    check: Callable[[dict], int]  # validates payload, returns row count for the audit log


ENDPOINTS = {
    "playbyplay": Endpoint("playbyplay", playbyplayv3.PlayByPlayV3, _check_pbp),
    "boxscore": Endpoint("boxscore", boxscoretraditionalv3.BoxScoreTraditionalV3, _check_box),
}


def call_with_backoff(label: str, fn: Callable[[], dict], check: Callable[[dict], int] | None = None) -> tuple[dict, int, int]:
    """Run fn with 2s -> 4s -> 8s backoff (plus jitter). Returns (payload, row_count, attempts)."""
    last_exc: Exception | None = None
    for attempt, delay in enumerate([0, *RETRY_DELAYS], start=1):
        if delay:
            wait = delay + random.uniform(0, 1)
            log.warning("%s: retry %d in %.1fs after %s", label, attempt - 1, wait, last_exc)
            time.sleep(wait)
        try:
            payload = fn()
            rows = check(payload) if check else 0
            return payload, rows, attempt
        except (requests.RequestException, JSONDecodeError, EmptyPayload, KeyError) as exc:
            last_exc = exc
    raise RuntimeError(f"{label}: failed after {len(RETRY_DELAYS) + 1} attempts: {last_exc}") from last_exc


def load_schedule(season: str, refresh: bool) -> list[dict[str, str]]:
    """Return [{game_id, game_date, game_type}] newest first, from a cached bronze schedule if present."""
    sched_dir = BRONZE_DIR / SOURCE / "schedule" / f"season={season}"
    cached = sorted(sched_dir.glob("schedule_*.json"))
    if cached and not refresh:
        path = cached[-1]
        log.info("using cached schedule %s", path)
        raw = json.loads(path.read_text())["payload"]
    else:
        params = {"player_or_team_abbreviation": "T", "season_nullable": season, "league_id_nullable": "00"}
        pulled_at = utc_now()
        raw, rows, attempts = call_with_backoff(
            "schedule", lambda: leaguegamefinder.LeagueGameFinder(**params).get_dict()
        )
        path = sched_dir / f"schedule_{ts_compact(pulled_at)}.json"
        nbytes = write_json_atomic(path, bronze_record(
            source=SOURCE, endpoint="schedule", params=params, pulled_at=pulled_at, payload=raw))
        audit(source=SOURCE, endpoint="schedule", status="ok", season=season, path=str(path),
              bytes=nbytes, attempts=attempts)
        log.info("wrote schedule %s", path)

    rs = raw["resultSets"][0]
    idx = {h: i for i, h in enumerate(rs["headers"])}
    games: dict[str, dict[str, str]] = {}
    for row in rs["rowSet"]:  # two rows per game (one per team)
        gid = row[idx["GAME_ID"]]
        if gid[:3] in GAME_TYPES:
            games[gid] = {"game_id": gid, "game_date": row[idx["GAME_DATE"]], "game_type": GAME_TYPES[gid[:3]]}
    return sorted(games.values(), key=lambda g: (g["game_date"], g["game_id"]), reverse=True)


def load_checkpoint() -> set[tuple[str, str]]:
    if not CHECKPOINT_PATH.exists():
        return set()
    done = set()
    with open(CHECKPOINT_PATH, encoding="utf-8") as f:
        for line in f:
            if line.strip():  # tolerate a torn last line from a hard kill
                try:
                    rec = json.loads(line)
                except JSONDecodeError:
                    continue
                done.add((rec["endpoint"], rec["game_id"]))
    return done


def fetch_game(ep: Endpoint, game: dict[str, str], season: str) -> Path:
    gid = game["game_id"]
    pulled_at = utc_now()
    t0 = time.monotonic()
    payload, rows, attempts = call_with_backoff(
        f"{ep.name} {gid}", lambda: ep.cls(game_id=gid).get_dict(), ep.check)
    path = (BRONZE_DIR / SOURCE / ep.name / f"season={season}" / f"game_date={game['game_date']}"
            / f"{gid}_{ts_compact(pulled_at)}.json")
    nbytes = write_json_atomic(path, bronze_record(
        source=SOURCE, endpoint=ep.name, params={"game_id": gid}, pulled_at=pulled_at, payload=payload,
        season=season, game_date=game["game_date"], game_type=game["game_type"]))
    audit(source=SOURCE, endpoint=ep.name, status="ok", season=season, game_id=gid, path=str(path),
          bytes=nbytes, rows=rows, attempts=attempts, seconds=round(time.monotonic() - t0, 2))
    append_jsonl(CHECKPOINT_PATH, {"endpoint": ep.name, "game_id": gid, "season": season,
                                   "path": str(path), "completed_at": utc_now().isoformat()})
    return path


def run(season: str, endpoints: list[str], limit: int | None, refresh_schedule: bool, max_consecutive_failures: int) -> int:
    games = load_schedule(season, refresh_schedule)
    done = load_checkpoint()
    todo = [(ENDPOINTS[e], g) for g in games for e in endpoints if (e, g["game_id"]) not in done]
    log.info("season %s: %d games, %d calls already done, %d to go", season, len(games),
             len(games) * len(endpoints) - len(todo), len(todo))
    if limit is not None:
        todo = todo[:limit]

    ok = failed = consecutive = 0
    try:
        for i, (ep, game) in enumerate(todo, start=1):
            try:
                fetch_game(ep, game, season)
                ok += 1
                consecutive = 0
            except RuntimeError as exc:
                failed += 1
                consecutive += 1
                log.error("%s", exc)
                audit(source=SOURCE, endpoint=ep.name, status="failed", season=season,
                      game_id=game["game_id"], error=str(exc))
                if consecutive >= max_consecutive_failures:
                    log.error("%d failures in a row; likely throttled or blocked. Stopping; rerun later to resume.",
                              consecutive)
                    break
            if i % 50 == 0 or i == len(todo):
                log.info("progress %d/%d (ok=%d failed=%d)", i, len(todo), ok, failed)
            time.sleep(random.uniform(*PAUSE_RANGE))
    except KeyboardInterrupt:
        log.warning("interrupted; progress is checkpointed, rerun the same command to resume")
    log.info("done: ok=%d failed=%d remaining=%d", ok, failed, len(todo) - ok)
    return 0 if failed == 0 else 2


def main() -> int:
    setup_logging()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--season", required=True, help="e.g. 2024-25")
    p.add_argument("--endpoints", nargs="+", choices=list(ENDPOINTS), default=list(ENDPOINTS))
    p.add_argument("--limit", type=int, help="max API calls this run (for smoke tests)")
    p.add_argument("--refresh-schedule", action="store_true", help="re-pull the schedule instead of using the cached one")
    p.add_argument("--max-consecutive-failures", type=int, default=5)
    args = p.parse_args()
    return run(args.season, args.endpoints, args.limit, args.refresh_schedule, args.max_consecutive_failures)


if __name__ == "__main__":
    sys.exit(main())
