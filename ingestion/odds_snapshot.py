"""Daily snapshot of NBA player prop lines from The Odds API -> bronze JSON.

Writes one file per pull:
    data/bronze/odds_api/player_props/pull_date=YYYY-MM-DD/props_<pulled_at>.json

Credit cost (The Odds API v4): listing events is free; each per-event odds call costs
(markets returned x regions). The script reads the quota headers after every call and
stops before a call would push remaining credits below --reserve.

Games already saved today or yesterday are skipped, and at most --max-games games are saved
per pull_date (UTC), earliest tip-off first. Reruns on the same day count toward the same cap.

Usage:
    python -m ingestion.odds_snapshot
    python -m ingestion.odds_snapshot --markets player_points --hours-ahead 24
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, timedelta
from typing import Any

import requests

from ingestion.common import BRONZE_DIR, audit, bronze_record, setup_logging, ts_compact, utc_now, write_json_atomic

log = logging.getLogger("odds_snapshot")

BASE_URL = "https://api.the-odds-api.com/v4"
SPORT = "basketball_nba"
SOURCE = "odds_api"
DEFAULT_MARKETS = ["player_points", "player_rebounds", "player_assists"]
RETRY_DELAYS = [2, 4, 8]


class OddsClient:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()
        self.remaining: int | None = None
        self.used: int | None = None

    def get(self, path: str, params: dict[str, Any]) -> tuple[Any, int]:
        """GET with retry on 429/5xx/network errors. Returns (json, credits charged by this call)."""
        for attempt, delay in enumerate([0, *RETRY_DELAYS]):
            if delay:
                log.warning("retrying %s in %ss (attempt %d)", path, delay, attempt + 1)
                time.sleep(delay)
            try:
                resp = self.session.get(f"{BASE_URL}{path}", params={**params, "apiKey": self.api_key}, timeout=30)
            except requests.RequestException as exc:
                # exc's text can contain the full URL, including apiKey, so log only its type
                log.warning("network error on %s: %s", path, type(exc).__name__)
                continue
            self._update_quota(resp)
            if resp.status_code == 429 or resp.status_code >= 500:
                log.warning("HTTP %s on %s", resp.status_code, path)
                continue
            if not resp.ok:
                # raise_for_status() would put the full URL, including apiKey, in the error text,
                # and callers save that text to bronze and the audit log
                raise requests.HTTPError(f"HTTP {resp.status_code} on {path}", response=resp)
            return resp.json(), int(resp.headers.get("x-requests-last", 0))
        raise RuntimeError(f"giving up on {path} after {len(RETRY_DELAYS) + 1} attempts")

    def _update_quota(self, resp: requests.Response) -> None:
        if "x-requests-remaining" in resp.headers:
            self.remaining = int(float(resp.headers["x-requests-remaining"]))
            self.used = int(float(resp.headers["x-requests-used"]))


def saved_event_ids(pull_date: date) -> set[str]:
    """Games whose prop lines were saved on pull_date. Games saved without any lines don't count, so they are retried."""
    folder = BRONZE_DIR / SOURCE / "player_props" / f"pull_date={pull_date:%Y-%m-%d}"
    ids: set[str] = set()
    for path in folder.glob("props_*.json"):
        event_odds = json.loads(path.read_text(encoding="utf-8"))["payload"]["event_odds"]
        ids.update(game["id"] for game in event_odds if game.get("bookmakers"))
    return ids


def choose_events(events: list[dict[str, Any]], saved_today: set[str], saved_yesterday: set[str],
                  max_games: int) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Returns (games to fetch, ids already saved, ids over the daily cap)."""
    already_saved = saved_today | saved_yesterday
    new = sorted((ev for ev in events if ev["id"] not in already_saved), key=lambda ev: ev["commence_time"])
    slots = max(0, max_games - len(saved_today))
    return new[:slots], [ev["id"] for ev in events if ev["id"] in already_saved], [ev["id"] for ev in new[slots:]]


def snapshot(client: OddsClient, markets: list[str], regions: str, hours_ahead: int, reserve: int,
             max_games: int) -> int:
    pulled_at = utc_now()
    window_end = pulled_at + timedelta(hours=hours_ahead)
    events_params = {
        "commenceTimeFrom": pulled_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "commenceTimeTo": window_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dateFormat": "iso",
    }
    events, _ = client.get(f"/sports/{SPORT}/events", events_params)
    audit(source=SOURCE, endpoint="events", status="ok", n_events=len(events), credits_remaining=client.remaining)
    log.info("%d events between now and %s; %s credits remaining", len(events), window_end, client.remaining)

    today = pulled_at.date()
    to_fetch, already_saved, over_cap = choose_events(
        events, saved_event_ids(today), saved_event_ids(today - timedelta(days=1)), max_games)
    log.info("fetching %d games; skipping %d already saved and %d over the %d-game daily cap",
             len(to_fetch), len(already_saved), len(over_cap), max_games)

    odds_params = {"regions": regions, "markets": ",".join(markets), "oddsFormat": "american", "dateFormat": "iso"}
    max_cost = len(markets) * len(regions.split(","))
    event_odds: list[Any] = []
    failed: list[dict[str, str]] = []
    skipped: list[str] = []
    credits_spent = 0

    for ev in to_fetch:
        eid = ev["id"]
        if client.remaining is not None and client.remaining - max_cost < reserve:
            log.warning("budget guard: %s remaining, reserve %s; skipping %s", client.remaining, reserve, eid)
            skipped.append(eid)
            continue
        try:
            data, cost = client.get(f"/sports/{SPORT}/events/{eid}/odds", odds_params)
        except (requests.HTTPError, RuntimeError) as exc:
            log.error("event %s failed: %s", eid, exc)
            failed.append({"event_id": eid, "error": str(exc)})
            audit(source=SOURCE, endpoint="event_odds", status="failed", event_id=eid, error=str(exc))
            continue
        credits_spent += cost
        event_odds.append(data)
        n_books = len(data.get("bookmakers", []))
        audit(source=SOURCE, endpoint="event_odds", status="ok", event_id=eid, credits=cost,
              n_bookmakers=n_books, credits_remaining=client.remaining)
        log.info("%s @ %s: %d bookmakers, %d credits", ev["away_team"], ev["home_team"], n_books, cost)

    status = "complete" if not (failed or skipped) else "partial"
    record = bronze_record(
        source=SOURCE,
        endpoint="player_props",
        params={"events": events_params, "odds": odds_params},
        pulled_at=pulled_at,
        payload={"events": events, "event_odds": event_odds},
        status=status,
        failed_events=failed,
        skipped_events=skipped,
        already_saved_events=already_saved,
        over_cap_events=over_cap,
        credits_spent=credits_spent,
        credits_remaining=client.remaining,
        credits_used=client.used,
    )
    path = BRONZE_DIR / SOURCE / "player_props" / f"pull_date={pulled_at:%Y-%m-%d}" / f"props_{ts_compact(pulled_at)}.json"
    nbytes = write_json_atomic(path, record)
    audit(source=SOURCE, endpoint="player_props", status=status, path=str(path), bytes=nbytes,
          n_events=len(events), n_event_odds=len(event_odds), credits_spent=credits_spent,
          credits_remaining=client.remaining)
    log.info("wrote %s (%s, %d bytes, %d credits spent, %s remaining)", path, status, nbytes, credits_spent, client.remaining)
    return 0 if status == "complete" else 2


def main() -> int:
    setup_logging()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--markets", nargs="+", default=DEFAULT_MARKETS)
    p.add_argument("--regions", default="us")
    p.add_argument("--hours-ahead", type=int, default=30, help="capture games starting within this window")
    p.add_argument("--reserve", type=int, default=25, help="never spend below this many remaining credits")
    p.add_argument("--max-games", type=int, default=5, help="most games to save per pull_date (UTC)")
    args = p.parse_args()

    api_key = os.environ.get("ODDS_API_KEY")
    if not api_key:
        log.error("ODDS_API_KEY is not set (put it in .env; see .env.example)")
        return 1
    return snapshot(OddsClient(api_key), args.markets, args.regions, args.hours_ahead, args.reserve,
                    args.max_games)


if __name__ == "__main__":
    sys.exit(main())
