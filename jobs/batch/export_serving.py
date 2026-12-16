#!/usr/bin/env python3
"""Exporte les tables Gold (Delta) vers le schema PostgreSQL `serving` pour
Superset et Grafana. Ecriture en mode "replace" (DELETE + INSERT) par table.
"""
from __future__ import annotations

import os
import sys
import time

from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-export-serving")
    conn = db.get_conn()

    stations = SP.read_delta(spark, S.silver("dim_stations"))
    cps = SP.read_delta(spark, S.silver("dim_charge_points"))
    tariffs = SP.read_delta(spark, S.silver("dim_tariffs"))

    dim_station = stations.alias("s").join(
        cps.groupBy("station_id").agg(
            F.count("*").alias("nb_charge_points"),
            F.max("power_kw").alias("max_power_kw"),
        ).alias("c"), "station_id", "left"
    ).select(
        F.col("s.station_id"), F.col("s.name"), F.col("s.city"), F.col("s.station_type"),
        F.col("s.latitude"), F.col("s.longitude"),
        F.coalesce(F.col("nb_charge_points"), F.lit(0)).alias("nb_charge_points"),
        F.col("max_power_kw"), F.col("s.updated_at").alias("updated_at"),
    )

    exports = [
        ("dim_station", dim_station,
         ["station_id", "name", "city", "station_type", "latitude", "longitude",
          "nb_charge_points", "max_power_kw", "updated_at"]),
        ("dim_charge_point", SP.read_delta(spark, S.gold("dim_charge_point")),
         ["charge_point_id", "station_id", "power_kw", "power_class", "connector_type",
          "firmware_version", "status", "is_active", "updated_at"]),
        ("dim_tariff", tariffs,
         ["tariff_id", "power_class", "price_per_kwh", "session_fee_eur", "valid_from",
          "valid_to", "updated_at"]),
        ("cube_usage", SP.read_delta(spark, S.gold("cube_usage")),
         ["city", "station_id", "power_class", "time_band", "day_type", "sessions",
          "energy_kwh", "revenue_eur", "avg_duration_min", "avg_energy_kwh",
          "energy_per_session", "updated_at"]),
        ("kpi_station_daily", SP.read_delta(spark, S.gold("kpi_station_daily")),
         ["station_id", "station_name", "city", "day", "sessions", "energy_kwh", "revenue_eur",
          "avg_duration_min", "busy_minutes", "fault_minutes", "capacity_minutes",
          "utilization_rate", "availability_rate", "updated_at"]),
        ("station_hourly_usage", SP.read_delta(spark, S.gold("station_hourly_usage")),
         ["station_id", "station_name", "city", "day", "hour", "sessions", "energy_kwh",
          "revenue_eur", "occupied_slots", "capacity_slots", "occupancy_rate", "updated_at"]),
    ]

    for table, df, cols in exports:
        t1 = time.time()
        n = db.export_df_to_pg(conn, df, "serving", table, columns=cols, mode="replace")
        db.log_health(conn, "export_serving", "serving", table, rows_in=n, rows_out=n,
                      latency_ms=int((time.time() - t1) * 1000), status="OK")
        print(f"[export] serving.{table}: {n} lignes")

    db.log_health(conn, "export_serving", "serving", "all", rows_in=len(exports), rows_out=len(exports),
                  latency_ms=int((time.time() - t0) * 1000), status="OK")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
