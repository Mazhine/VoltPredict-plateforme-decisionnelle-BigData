#!/usr/bin/env python3
"""Purge ciblee des donnees temps reel (outil de maintenance / reinitialisation demo).

Supprime dans MinIO les tables Delta et checkpoints du chemin speed (sans toucher
au batch ni aux dimensions), pour permettre de rejouer proprement le flux.
Usage : docker compose exec airflow /opt/venv-jobs/bin/python /opt/voltpredict/docker/reset_realtime.py
"""
from __future__ import annotations

import os
import sys

import boto3
from botocore.client import Config

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from config import settings as S  # noqa: E402

PREFIXES = [
    "bronze/events_raw/",
    "silver/charger_status_events/",
    "silver/session_events/",
    "silver/quarantine_charger_status/",
    "silver/quarantine_session_events/",
    "gold/realtime_kpi_minute/",
    "gold/charger_status_current/",
    "_checkpoints/bronze_events/",
    "_checkpoints/transform_events/",
]


def main() -> int:
    bucket = S.LAKEHOUSE_ROOT.replace("s3a://", "").split("/")[0]
    s3 = boto3.client(
        "s3",
        endpoint_url=S.MINIO_ENDPOINT,
        aws_access_key_id=S.MINIO_ACCESS_KEY,
        aws_secret_access_key=S.MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    for prefix in PREFIXES:
        keys = []
        token = None
        while True:
            kwargs = {"Bucket": bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kwargs)
            keys.extend([{"Key": obj["Key"]} for obj in resp.get("Contents", [])])
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        for start in range(0, len(keys), 1000):
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[start:start + 1000], "Quiet": True})
        print(f"[reset] {prefix} -> {len(keys)} objet(s) supprime(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
