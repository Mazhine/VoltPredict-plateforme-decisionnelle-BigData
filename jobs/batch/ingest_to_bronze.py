#!/usr/bin/env python3
"""Etape Bronze (volet batch) : ingestion brute des exports CSV vers Delta.

Aucune transformation metier : les colonnes restent en texte, on ajoute
uniquement les metadonnees d'ingestion (_ingested_at, _source_file, _batch_id).
"""
from __future__ import annotations

import os
import sys
import time
import uuid
from datetime import datetime

from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

FILES = [
    ("sessions_batch_raw", "sessions_history.csv"),
    ("faults_batch_raw", "fault_intervals.csv"),
    ("stations_batch_raw", "stations.csv"),
    ("charge_points_batch_raw", "charge_points.csv"),
    ("tariffs_batch_raw", "tariffs.csv"),
    ("holidays_batch_raw", "holidays.csv"),
]


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-ingest-bronze")
    conn = db.get_conn()
    batch_id = datetime.now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    for key, filename in FILES:
        path = os.path.join(S.DATA_DIR, filename)
        df = (spark.read.option("header", "true").option("inferSchema", "false")
              .option("multiLine", "true").option("escape", '"').csv(path))
        df = (df.withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_source_file", F.lit(filename))
                .withColumn("_batch_id", F.lit(batch_id)))
        out = S.bronze(key)
        SP.write_delta(df, out, mode="overwrite")
        n = df.count()
        db.log_health(conn, "ingest_to_bronze", "bronze", key, rows_in=n, rows_out=n,
                      latency_ms=int((time.time() - t0) * 1000), status="OK", batch_id=batch_id,
                      details={"source": filename, "path": out})
        print(f"[bronze] {key}: {n} lignes -> {out}")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
