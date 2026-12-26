"""Upload local bronze files that S3 doesn't have yet.

Compares data/bronze with s3://<bucket>/bronze and sends only what is missing, so it is safe to
rerun and catches up on its own after nights when nobody was signed in to AWS. It never deletes
anything, locally or in S3. Kept separate from the ingestion scripts so an expired AWS sign-in
can never lose a snapshot.

Needs the AWS CLI (2.32.0 or later) and a current sign-in, which lasts up to 12 hours:
    aws login --profile hoopstream

Usage:
    python -m ingestion.upload_s3 --dry-run   # list what would be uploaded
    python -m ingestion.upload_s3
"""
from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys

from ingestion.common import BRONZE_DIR, setup_logging

log = logging.getLogger("upload_s3")

BUCKET = os.environ.get("HOOPSTREAM_S3_BUCKET", "nba-lake-dbfelipe")
PROFILE = os.environ.get("HOOPSTREAM_AWS_PROFILE", "hoopstream")


def signed_in() -> bool:
    """Ask AWS who we are. Fails if we never signed in or the sign-in has expired."""
    result = subprocess.run(["aws", "sts", "get-caller-identity", "--profile", PROFILE],
                            capture_output=True, text=True)
    if result.returncode != 0:
        log.error("AWS sign-in check failed: %s", result.stderr.strip())
    return result.returncode == 0


def sync_command(dry_run: bool) -> list[str]:
    cmd = ["aws", "s3", "sync", str(BRONZE_DIR), f"s3://{BUCKET}/bronze", "--profile", PROFILE,
           "--exclude", "*", "--include", "*.json",  # skips half-written .json.tmp files and .DS_Store
           "--size-only",  # bronze files never change once written, so ignore timestamps
           "--no-progress"]
    return cmd + ["--dryrun"] if dry_run else cmd


def main() -> int:
    setup_logging()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true", help="list what would be uploaded without sending it")
    args = p.parse_args()

    if not BRONZE_DIR.is_dir():
        log.error("no bronze folder at %s", BRONZE_DIR)
        return 1
    try:
        if not signed_in():
            log.error("nothing uploaded; run: aws login --profile %s", PROFILE)
            return 1
        code = subprocess.run(sync_command(args.dry_run)).returncode
    except FileNotFoundError:
        log.error("AWS CLI not found; run: brew install awscli")
        return 1
    if code != 0:
        log.error("upload did not finish (aws exit code %d); rerun to send the rest", code)
        return code
    log.info("%s s3://%s/bronze", "dry run finished for" if args.dry_run else "S3 is up to date:", BUCKET)
    return 0


if __name__ == "__main__":
    sys.exit(main())
