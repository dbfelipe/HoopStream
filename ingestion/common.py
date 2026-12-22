"""Shared ingestion helpers: local lake paths, timestamps, atomic bronze writes, audit log.

The local data/ directory mirrors the S3 bucket layout, so `aws s3 sync data/bronze
s3://<bucket>/bronze` uploads bronze without any path rewriting.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(REPO_ROOT / ".env")

DATA_DIR = Path(os.environ.get("HOOPSTREAM_DATA_DIR", REPO_ROOT / "data"))
BRONZE_DIR = DATA_DIR / "bronze"
OPS_DIR = DATA_DIR / "ops"

# Query params that must never be written to bronze or the audit log.
SECRET_PARAMS = {"apiKey", "api_key"}


def setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def ts_compact(dt: datetime) -> str:
    """20250116T081203Z: the pulled_at suffix used in every bronze file name."""
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def scrub(params: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in params.items() if k not in SECRET_PARAMS}


def bronze_record(
    *, source: str, endpoint: str, params: dict[str, Any], pulled_at: datetime, payload: Any, **extra: Any
) -> dict[str, Any]:
    """Wrap a raw API response with lineage metadata. `payload` is stored exactly as received."""
    meta = {
        "source": source,
        "endpoint": endpoint,
        "params": scrub(params),
        "pulled_at": pulled_at.astimezone(timezone.utc).isoformat(),
        **extra,
    }
    return {"_meta": meta, "payload": payload}


def write_json_atomic(path: Path, obj: Any) -> int:
    """Write via temp file + rename so a crash never leaves a truncated bronze file. Returns bytes written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    data = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return len(data)


def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str) + "\n")
        f.flush()
        os.fsync(f.fileno())


def audit(*, source: str, endpoint: str, status: str, **fields: Any) -> None:
    """One row per API call. Becomes the ops/ingestion_audit Delta table once loaded to S3."""
    now = utc_now()
    append_jsonl(
        OPS_DIR / "ingestion_audit" / f"run_date={now:%Y-%m-%d}" / "audit.jsonl",
        {"logged_at": now.isoformat(), "source": source, "endpoint": endpoint, "status": status, **fields},
    )
