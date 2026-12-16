#!/usr/bin/env python3
"""Etape Silver (volet batch) : nettoyage, typage, deduplication, quarantaine.

- sessions_history : rejet des lignes invalides vers silver/quarantine_sessions_history
- fault_intervals, holidays : typage/validation
- dimensions (stations, charge_points, tariffs) : MERGE upsert pour preserver
  les mises a jour issues du CDC Debezium.
"""
from __future__ import annotations

import os
import sys
import time
import uuid
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402


def _cast(col, dtype):
    return F.col(col).cast(dtype)


def build_sessions(spark, conn, batch_id):
    t0 = time.time()
    raw = SP.read_delta(spark, S.bronze("sessions_batch_raw"))
    rows_in = raw.count()

    df = raw.select(
        F.trim("session_id").alias("session_id"),
        F.trim("charge_point_id").alias("charge_point_id"),
        F.trim("subscriber_key").alias("subscriber_key"),
        F.to_timestamp("start_ts").alias("start_ts"),
        F.to_timestamp("end_ts").alias("end_ts"),
        F.col("duration_min").cast("double").alias("duration_min"),
        F.col("energy_kwh").cast("double").alias("energy_kwh"),
        F.col("start_soc_pct").cast("int").alias("start_soc_pct"),
        F.col("end_soc_pct").cast("int").alias("end_soc_pct"),
        F.trim("tariff_id").alias("tariff_id"),
        F.col("cost_eur").cast("double").alias("cost_eur"),
        F.trim("status").alias("status"),
        F.col("meter_start_kwh").cast("double").alias("meter_start_kwh"),
        F.col("meter_end_kwh").cast("double").alias("meter_end_kwh"),
        F.col("_ingested_at"),
        F.col("_source_file"),
        F.col("_batch_id"),
    )

    reasons = []
    reasons.append(F.when(F.col("session_id").isNull() | (F.col("session_id") == ""), F.lit("session_id manquant")))
    reasons.append(F.when(~F.col("charge_point_id").rlike(r"^CP-\d{4}$"), F.lit("charge_point_id invalide")))
    reasons.append(F.when(F.col("start_ts").isNull(), F.lit("start_ts invalide")))
    reasons.append(F.when(F.col("end_ts").isNull(), F.lit("end_ts manquant")))
    reasons.append(F.when(F.col("end_ts") <= F.col("start_ts"), F.lit("end_ts <= start_ts")))
    reasons.append(F.when(~F.col("duration_min").between(1, 1440), F.lit("duration_min hors bornes")))
    reasons.append(F.when(~(F.col("energy_kwh") > 0) | (F.col("energy_kwh") > 400), F.lit("energy_kwh invalide")))
    reasons.append(F.when(~(F.col("cost_eur") >= 0), F.lit("cost_eur negatif")))
    reasons.append(F.when(~F.col("status").isin("COMPLETED", "INTERRUPTED"), F.lit("status inconnu")))
    bad = F.concat_ws("; ", *[r.otherwise(None) for r in reasons])
    df = df.withColumn("_reject_reason", bad)
    df = df.withColumn("_reject_reason", F.when(F.col("_reject_reason") == "", F.lit(None)).otherwise(F.col("_reject_reason")))

    valid = df.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    quarantine = df.filter(F.col("_reject_reason").isNotNull())

    # Deduplication sur session_id (les doublons exacts sont comptes comme rejetes)
    before = valid.count()
    valid_dedup = valid.dropDuplicates(["session_id"])
    after = valid_dedup.count()
    dup_count = before - after

    SP.write_delta(valid_dedup, S.silver("sessions_history"), mode="overwrite")
    q_df = quarantine.unionByName(
        valid.join(valid_dedup, on=["session_id"], how="left_anti")
             .withColumn("_reject_reason", F.lit("doublon session_id"))
             .select(*quarantine.columns)
    )
    SP.write_delta(q_df, S.silver("quarantine_sessions"), mode="overwrite")
    rej = rows_in - after
    db.log_health(conn, "build_silver", "silver", "sessions_history", rows_in=rows_in, rows_out=after,
                  rows_rejected=rej, latency_ms=int((time.time() - t0) * 1000), status="OK",
                  batch_id=batch_id, details={"doublons": dup_count})
    print(f"[silver] sessions_history: {rows_in} -> {after} (rejetes: {rej}, dont doublons: {dup_count})")
    return after


def build_faults(spark, conn, batch_id):
    t0 = time.time()
    raw = SP.read_delta(spark, S.bronze("faults_batch_raw"))
    df = raw.select(
        F.trim("fault_id").alias("fault_id"),
        F.trim("charge_point_id").alias("charge_point_id"),
        F.to_timestamp("fault_start_ts").alias("fault_start_ts"),
        F.to_timestamp("fault_end_ts").alias("fault_end_ts"),
        F.trim("fault_type").alias("fault_type"),
        F.trim("severity").alias("severity"),
    )
    ok = (F.col("fault_id").isNotNull() & F.col("charge_point_id").rlike(r"^CP-\d{4}$")
          & F.col("fault_start_ts").isNotNull() & F.col("fault_end_ts").isNotNull()
          & (F.col("fault_end_ts") > F.col("fault_start_ts"))
          & F.col("severity").isin("LOW", "MEDIUM", "HIGH"))
    rows_in = df.count()
    valid = df.filter(ok).dropDuplicates(["fault_id"])
    SP.write_delta(valid, S.silver("fault_intervals"), mode="overwrite")
    out = valid.count()
    db.log_health(conn, "build_silver", "silver", "fault_intervals", rows_in=rows_in, rows_out=out,
                  rows_rejected=rows_in - out, latency_ms=int((time.time() - t0) * 1000),
                  status="OK", batch_id=batch_id)
    print(f"[silver] fault_intervals: {rows_in} -> {out}")
    return out


def build_dims(spark, conn, batch_id):
    t0 = time.time()
    now_col = F.current_timestamp()

    stations = SP.read_delta(spark, S.bronze("stations_batch_raw")).select(
        F.trim("station_id").alias("station_id"), F.trim("name").alias("name"),
        F.trim("city").alias("city"), F.trim("address").alias("address"),
        _cast("latitude", "double").alias("latitude"),
        _cast("longitude", "double").alias("longitude"),
        F.trim("station_type").alias("station_type"),
        _cast("opening_year", "int").alias("opening_year"),
    ).withColumn("updated_at", now_col)
    SP.upsert_delta(spark, stations, S.silver("dim_stations"), "station_id")

    cps = SP.read_delta(spark, S.bronze("charge_points_batch_raw")).select(
        F.trim("charge_point_id").alias("charge_point_id"), F.trim("station_id").alias("station_id"),
        _cast("power_kw", "double").alias("power_kw"),
        F.trim("connector_type").alias("connector_type"),
        F.trim("firmware_version").alias("firmware_version"),
        F.trim("status").alias("status"),
        _cast("is_active", "boolean").alias("is_active"),
    ).withColumn("updated_at", now_col)
    SP.upsert_delta(spark, cps, S.silver("dim_charge_points"), "charge_point_id")

    tariffs = SP.read_delta(spark, S.bronze("tariffs_batch_raw")).select(
        F.trim("tariff_id").alias("tariff_id"), F.trim("power_class").alias("power_class"),
        _cast("price_per_kwh", "double").alias("price_per_kwh"),
        _cast("session_fee_eur", "double").alias("session_fee_eur"),
        _cast("valid_from", "date").alias("valid_from"),
        _cast("valid_to", "date").alias("valid_to"),
    ).withColumn("updated_at", now_col)
    SP.upsert_delta(spark, tariffs, S.silver("dim_tariffs"), "tariff_id")

    holidays = SP.read_delta(spark, S.bronze("holidays_batch_raw")).select(
        _cast("date", "date").alias("date"), F.trim("holiday_name").alias("holiday_name")
    )
    SP.write_delta(holidays.dropDuplicates(["date"]), S.silver("holidays"), mode="overwrite")

    for name in ("dim_stations", "dim_charge_points", "dim_tariffs"):
        n = SP.read_delta(spark, S.silver(name)).count()
        db.log_health(conn, "build_silver", "silver", name, rows_in=n, rows_out=n,
                      latency_ms=int((time.time() - t0) * 1000), status="OK", batch_id=batch_id)
        print(f"[silver] {name}: {n}")
    print(f"[silver] holidays: {holidays.count()}")


def main():
    spark = SP.get_spark("voltpredict-build-silver")
    conn = db.get_conn()
    batch_id = datetime.now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    build_dims(spark, conn, batch_id)
    build_sessions(spark, conn, batch_id)
    build_faults(spark, conn, batch_id)
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
