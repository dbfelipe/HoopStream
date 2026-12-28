# HoopStream

An AWS lakehouse for NBA player prop prediction: it ingests 15 seasons of NBA stats plus daily prop lines, refines them through bronze → silver → gold → serving Delta tables with PySpark, and produces a daily P(over) for player points, rebounds and assists. It's built to show data engineering work (incremental MERGE loads, SCD2 dimensions, data quality quarantine, orchestration) and to run daily for under $5/month.

```
nba_api, The Odds API ─► local Python ingestion ─► S3 bronze (raw JSON)
                                                     │  PySpark (EMR Serverless / Databricks)
                                                     ▼
                                silver (typed, deduped) ─► gold (star schema, SCD2) ─► serving (features, predictions)
                                                                                          │
                                                          Python model (Poisson → XGBoost) ┴► Streamlit
                        Airflow orchestrates backfill, daily, and weekly maintenance DAGs
```

## Status

| Component | State |
|---|---|
| `ingestion/odds_snapshot.py` (daily prop lines) | working |
| `ingestion/nba_backfill.py` (resumable, one season) | working |
| `ingestion/upload_s3.py` (bronze to S3) | working (run by hand after `aws login`) |
| `spark_jobs/bronze_to_silver.py` | in progress (`flatten_box_scores` still to write) |
| `spark_jobs/` silver_to_gold, build_features | not started |
| `dags/` Airflow | not started |
| `dashboard/` Streamlit | not started |

## Repo layout

```
ingestion/     Local Python ingestion → data/bronze (mirrors the S3 bucket layout)
spark_jobs/    PySpark jobs: bronze_to_silver, silver_to_gold, build_features
tests/         Tests for the Spark jobs, on small fake files
dags/          Airflow DAGs: backfill, daily, weekly OPTIMIZE/VACUUM
dashboard/     Streamlit app: predictions, line history, DQ quarantine counts
data/          Local lake, gitignored: bronze/ and ops/ (audit log, checkpoints)
```

## Setup

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # add ODDS_API_KEY
```

## Ingestion

### Daily prop lines

```bash
python -m ingestion.odds_snapshot
```

Captures `player_points`, `player_rebounds` and `player_assists` for games starting in the next 30 hours and writes one file per pull to `data/bronze/odds_api/player_props/pull_date=YYYY-MM-DD/props_<pulled_at>.json`. Historical prop odds are mostly paid, so these saved snapshots become the project's line history.

**Credit budget:** listing events is free; each game costs markets × regions credits (3 by default). The script saves at most 5 games per UTC day (`--max-games`), earliest tip-off first, and skips games already saved that day or the day before. That is at most 15 credits a day, about 450 a month, which fits the 500-credit free plan. The script reads the quota headers after every call and stops before remaining credits fall below `--reserve`. Every run records credits spent and remaining in the file's `_meta` and in the audit log.

### NBA stats backfill

```bash
python -m ingestion.nba_backfill --season 2024-25 --limit 6   # smoke test
python -m ingestion.nba_backfill --season 2024-25             # full season, ~2,640 calls
```

- **Schedule:** one `LeagueGameFinder` call per season, keeping regular season (`002`), playoffs (`004`), play-in (`005`) and the NBA Cup final (`006`, labeled `cup_final` so it can be left out of season averages).
- **Per game, newest first:** `PlayByPlayV3` and `BoxScoreTraditionalV3`, one file per call under `data/bronze/nba_api/<endpoint>/season=/game_date=/<game_id>_<pulled_at>.json`.
- **Resumable:** each completed (endpoint, game_id) is appended to `data/ops/checkpoints/backfill_completed.jsonl` after its file is written atomically. Rerun the same command after a crash, throttle or Ctrl+C.
- **Polite:** 0.8–1.6 s between calls, 2 s → 4 s → 8 s backoff with jitter, payload validation (an empty play-by-play counts as a retryable failure), and it stops after 5 consecutive failures.
- **Runs locally:** stats.nba.com blocks most cloud IPs.

### Bronze file format

Every bronze file wraps the untouched API response with lineage metadata. API keys are never written to disk.

```json
{"_meta": {"source": "nba_api", "endpoint": "playbyplay", "params": {...}, "pulled_at": "...", "season": "...", "game_date": "...", "game_type": "..."},
 "payload": { ...raw response... }}
```

Each API call also appends a row to `data/ops/ingestion_audit/run_date=*/audit.jsonl` (status, bytes, row count, attempts, latency). This becomes the `ops/ingestion_audit` table.

### Uploading to S3

```bash
aws login --profile hoopstream              # browser sign-in, lasts up to 12 hours
python -m ingestion.upload_s3 --dry-run     # list what would be uploaded
python -m ingestion.upload_s3
```

Needs the AWS CLI 2.32.0 or later (`brew install awscli`). `data/bronze` mirrors `s3://nba-lake-dbfelipe/bronze`, and the script sends only the files S3 is missing. It is a separate step on purpose: ingestion always saves locally first, so an expired AWS sign-in never loses data, and the next upload catches up. It never deletes anything.

## Bronze to silver

Needs Java 17 (`brew install openjdk@17`). The job finds the Homebrew copy by itself.

```bash
python -m spark_jobs.bronze_to_silver --season 2024-25                              # everything
python -m spark_jobs.bronze_to_silver --season 2024-25 --tables games play_by_play  # some tables
python -m unittest tests.test_box_scores                                            # tests for one file
```

Writes Delta tables to `data/silver/`: `games`, `players`, `player_box_scores`, `play_by_play`, `player_prop_odds` and `quarantine`. Each run reads the whole season and MERGEs it, so a rerun changes nothing and a newer pull of a game replaces the old rows. Rows that break a rule go to `quarantine` with the reason. Odds cover the current season, so load 2026-27 as well to match their player names.
