#!/usr/bin/env python3
"""Reconciliation Lambda batch / speed dans Gold.

Principe : sur les dernieres heures completes avant la fin de l'historique batch,
les sessions terminees sont presentes a la fois :
  - dans le chemin batch  (gold/fact_sessions, issues des exports CSV)
  - dans le chemin speed  (gold/realtime_kpi_minute, issues du rejeu Kafka)
On compare nombre de sessions et energie kWh par heure, avec un statut
OK / WARN / ALERT, puis on expose le resultat dans gold + serving.reconciliation.
"""
from __future__ import annotations

import os
import sys
import time
from datetime import timedelta

from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

RT_SCHEMA = T.StructType([
    T.StructField("minute_ts", T.TimestampType()),
    T.StructField("session_ended", T.IntegerType()),
    T.StructField("energy_kwh", T.DoubleType()),
])

OUT_COLS = ["hour_ts", "batch_sessions", "stream_sessions", "batch_energy_kwh", "stream_energy_kwh",
            "sessions_diff_pct", "energy_diff_pct", "status", "computed_at"]


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-reconcile")
    conn = db.get_conn()

    fact = SP.read_delta(spark, S.gold("fact_sessions"))
    batch_end = fact.agg(F.max("end_ts")).first()[0]
    if batch_end is None:
        raise RuntimeError("fact_sessions est vide : lancer le DAG batch avant la reconciliation")
    # Fenetre = dernieres heures pleines terminees avant la fin de l'historique batch
    win_end_dt = batch_end.replace(minute=0, second=0, microsecond=0)
    win_start_dt = win_end_dt - timedelta(hours=S.RECON_OVERLAP_HOURS)
    win_end = F.lit(win_end_dt)
    win_start = F.lit(win_start_dt)

    batch_h = fact.filter((F.col("end_ts") >= win_start) & (F.col("end_ts") < win_end)) \
        .groupBy(F.date_trunc("hour", F.col("end_ts")).alias("hour_ts")) \
        .agg(F.count("*").cast("long").alias("batch_sessions"),
             F.round(F.sum("energy_kwh"), 3).alias("batch_energy_kwh"))

    rt_path = S.gold("realtime_kpi_minute")
    if SP.table_exists(spark, rt_path):
        rt = SP.read_delta(spark, rt_path).select("minute_ts", "session_ended", "energy_kwh")
        has_stream = rt.filter((F.col("minute_ts") >= win_start) & (F.col("minute_ts") < win_end)).count() > 0
    else:
        rt = spark.createDataFrame([], RT_SCHEMA)
        has_stream = False

    stream_h = rt.filter((F.col("minute_ts") >= win_start) & (F.col("minute_ts") < win_end)) \
        .groupBy(F.date_trunc("hour", F.col("minute_ts")).alias("hour_ts")) \
        .agg(F.coalesce(F.sum("session_ended"), F.lit(0)).cast("long").alias("stream_sessions"),
             F.round(F.coalesce(F.sum("energy_kwh"), F.lit(0.0)), 3).alias("stream_energy_kwh"))

    # Grille d'heures pour afficher aussi les heures sans evenement
    hours = batch_h.select("hour_ts").union(stream_h.select("hour_ts")).distinct()
    joined = hours.join(batch_h, "hour_ts", "left").join(stream_h, "hour_ts", "left") \
        .fillna({"batch_sessions": 0, "stream_sessions": 0, "batch_energy_kwh": 0.0, "stream_energy_kwh": 0.0}) \
        .withColumn("sessions_diff_pct", F.when(F.col("batch_sessions") == 0, F.lit(0.0))
                    .otherwise(F.round(F.abs(F.col("stream_sessions") - F.col("batch_sessions"))
                                       / F.col("batch_sessions") * 100.0, 2))) \
        .withColumn("energy_diff_pct", F.when(F.col("batch_energy_kwh") == 0, F.lit(0.0))
                    .otherwise(F.round(F.abs(F.col("stream_energy_kwh") - F.col("batch_energy_kwh"))
                                       / F.col("batch_energy_kwh") * 100.0, 2))) \
        .withColumn("status", F.when(F.lit(not has_stream), F.lit("EN_ATTENTE"))
                    .when((F.col("sessions_diff_pct") <= 1.0) & (F.col("energy_diff_pct") <= 1.0), F.lit("OK"))
                    .when((F.col("sessions_diff_pct") <= 5.0) & (F.col("energy_diff_pct") <= 5.0), F.lit("WARN"))
                    .otherwise(F.lit("ALERT"))) \
        .withColumn("computed_at", F.current_timestamp()) \
        .select(*OUT_COLS).orderBy("hour_ts")

    SP.write_delta(joined, S.gold("reconciliation_hourly"), mode="overwrite")
    n = db.export_df_to_pg(conn, joined, "serving", "reconciliation", columns=OUT_COLS, mode="replace")
    summary = joined.groupBy("status").count().collect()
    db.log_health(conn, "reconcile", "gold", "reconciliation_hourly", rows_in=n, rows_out=n,
                  latency_ms=int((time.time() - t0) * 1000), status="OK",
                  details={"window_start": str(win_start), "window_end": str(batch_end),
                           "has_stream": bool(has_stream),
                           "statuses": {r["status"]: r["count"] for r in summary}})
    print(f"[reconcile] {n} heures comparees (fenetre {S.RECON_OVERLAP_HOURS}h, stream={has_stream})")
    for r in joined.collect():
        print(f"  {r['hour_ts']} batch={r['batch_sessions']} stream={r['stream_sessions']} "
              f"energy_batch={r['batch_energy_kwh']} energy_stream={r['stream_energy_kwh']} status={r['status']}")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
