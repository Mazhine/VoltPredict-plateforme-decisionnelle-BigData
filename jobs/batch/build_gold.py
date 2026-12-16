#!/usr/bin/env python3
"""Etape Gold (volet batch) : dimensions, fait, cube analytique (Spark SQL) et KPI.

Tables produites dans le lakehouse Delta :
  - gold/dim_charge_point     (dimension denormalisee borne + station)
  - gold/fact_sessions        (fait : une ligne par session terminee)
  - gold/station_hourly_usage (occupation horaire par station)
  - gold/kpi_station_daily    (KPI quotidiens : utilisation, disponibilite estimee, defauts)
  - gold/cube_usage           (cube analytique multi-dimensions via GROUPING SETS)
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


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-build-gold")
    conn = db.get_conn()
    batch_id = datetime.now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    now_col = F.current_timestamp()

    stations = SP.read_delta(spark, S.silver("dim_stations"))
    cps = SP.read_delta(spark, S.silver("dim_charge_points"))
    sessions = SP.read_delta(spark, S.silver("sessions_history"))
    faults = SP.read_delta(spark, S.silver("fault_intervals"))

    # ------------------------------------------------------------------ dim
    dim_cp = cps.join(stations.select("station_id", F.col("name").alias("station_name"), "city",
                                      "station_type", "latitude", "longitude"), "station_id", "left") \
        .withColumn("power_class",
                    F.when(F.col("power_kw") <= 11.0, "SLOW")
                     .when(F.col("power_kw") <= 22.0, "SEMI")
                     .when(F.col("power_kw") <= 50.0, "FAST")
                     .otherwise("HPC")) \
        .select("charge_point_id", "station_id", "station_name", "city", "station_type",
                "latitude", "longitude", "power_kw", "power_class", "connector_type",
                "firmware_version", "status", "is_active", "updated_at")
    SP.write_delta(dim_cp, S.gold("dim_charge_point"), mode="overwrite")

    # ---------------------------------------------------------------- fact
    sessions.createOrReplaceTempView("silver_sessions")
    dim_cp.createOrReplaceTempView("gold_dim_cp")
    fact = spark.sql("""
        SELECT s.session_id,
               s.charge_point_id,
               c.station_id,
               c.station_name,
               c.city,
               c.station_type,
               c.power_class,
               c.connector_type,
               s.subscriber_key,
               s.tariff_id,
               s.start_ts,
               s.end_ts,
               to_date(s.start_ts) AS date_key,
               hour(s.start_ts) AS hour,
               ((dayofweek(s.start_ts) + 5) % 7) + 1 AS day_of_week,
               CASE WHEN ((dayofweek(s.start_ts) + 5) % 7) + 1 >= 6 THEN true ELSE false END AS is_weekend,
               CASE WHEN hour(s.start_ts) < 6 THEN 'NUIT'
                    WHEN hour(s.start_ts) < 10 THEN 'MATIN'
                    WHEN hour(s.start_ts) < 16 THEN 'JOURNEE'
                    WHEN hour(s.start_ts) < 20 THEN 'SOIR'
                    ELSE 'SOIREE' END AS time_band,
               s.duration_min,
               s.energy_kwh,
               s.cost_eur AS revenue_eur,
               s.cost_eur,
               s.status
        FROM silver_sessions s
        JOIN gold_dim_cp c ON s.charge_point_id = c.charge_point_id
    """).withColumn("day_type", F.when(F.col("is_weekend"), F.lit("Weekend")).otherwise(F.lit("Semaine"))) \
       .withColumn("updated_at", now_col)
    SP.write_delta(fact, S.gold("fact_sessions"), mode="overwrite")
    orphan = sessions.count() - fact.count()
    db.log_health(conn, "build_gold", "gold", "fact_sessions", rows_in=sessions.count(),
                  rows_out=fact.count(), rows_rejected=orphan, status="OK", batch_id=batch_id,
                  latency_ms=int((time.time() - t0) * 1000))
    print(f"[gold] fact_sessions: {fact.count()} lignes (orphelines ignorees: {orphan})")

    # ------------------------------------------------ occupation horaire
    nb_points = cps.groupBy("station_id").agg(F.count("*").alias("nb_points"))
    hourly = fact.groupBy("station_id", "station_name", "city", "date_key", "hour").agg(
        F.count("*").alias("sessions"),
        F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
        F.round(F.sum("revenue_eur"), 2).alias("revenue_eur"),
        F.round(F.sum("duration_min"), 1).alias("busy_minutes"),
    ).join(nb_points, "station_id", "left") \
     .withColumn("capacity_slots", F.col("nb_points") * 2) \
     .withColumn("occupied_slots", F.round(F.least(F.col("busy_minutes") / 30.0,
                                                     F.col("capacity_slots").cast("double")), 2)) \
     .withColumn("occupancy_rate", F.round(F.least(F.col("occupied_slots") / F.col("capacity_slots"), F.lit(1.0)), 4)) \
     .withColumn("day", F.col("date_key")) \
     .withColumn("updated_at", now_col) \
     .select("station_id", "station_name", "city", "day", "hour", "sessions", "energy_kwh",
             "revenue_eur", "occupied_slots", "capacity_slots", "occupancy_rate", "updated_at")
    SP.write_delta(hourly, S.gold("station_hourly_usage"), mode="overwrite")
    print(f"[gold] station_hourly_usage: {hourly.count()} lignes")

    # ------------------------------------------------------- KPI quotidiens
    daily = fact.groupBy("station_id", "station_name", "city", "date_key").agg(
        F.count("*").alias("sessions"),
        F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
        F.round(F.sum("revenue_eur"), 2).alias("revenue_eur"),
        F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
        F.sum("duration_min").alias("busy_minutes"),
    )
    fault_station = faults.join(dim_cp.select("charge_point_id", "station_id"), "charge_point_id", "left") \
        .withColumn("day", F.explode(F.sequence(F.to_date("fault_start_ts"), F.to_date("fault_end_ts"))))
    day_start = F.col("day").cast("timestamp")
    next_day = F.date_add(F.col("day"), 1).cast("timestamp")
    overlap_sec = F.unix_timestamp(F.least(F.col("fault_end_ts"), next_day)) - \
        F.unix_timestamp(F.greatest(F.col("fault_start_ts"), day_start))
    fault_daily = fault_station.withColumn("minutes", F.greatest(F.lit(0.0), overlap_sec / 60.0)) \
        .groupBy("station_id", "day").agg(F.round(F.sum("minutes"), 1).alias("fault_minutes"))

    fault_daily = fault_daily.select(F.col("station_id").alias("f_station_id"),
                                     F.col("day").alias("f_day"), "fault_minutes")
    kpi = daily.join(nb_points, "station_id", "left") \
        .join(fault_daily, (F.col("station_id") == F.col("f_station_id")) & (F.col("date_key") == F.col("f_day")), "left") \
        .withColumn("fault_minutes", F.coalesce(F.col("fault_minutes"), F.lit(0.0))) \
        .withColumn("capacity_minutes", F.col("nb_points") * 1440.0) \
        .withColumn("busy_minutes", F.least(F.col("busy_minutes"), F.col("capacity_minutes"))) \
        .withColumn("utilization_rate", F.round(F.col("busy_minutes") / F.col("capacity_minutes"), 4)) \
        .withColumn("availability_rate", F.round(F.lit(1.0) - F.least(F.lit(1.0),
                    (F.col("busy_minutes") + F.col("fault_minutes")) / F.col("capacity_minutes")), 4)) \
        .withColumn("day", F.col("date_key")) \
        .withColumn("updated_at", now_col) \
        .select("station_id", "station_name", "city", "day", "sessions", "energy_kwh", "revenue_eur",
                "avg_duration_min", "busy_minutes", "fault_minutes", "capacity_minutes",
                "utilization_rate", "availability_rate", "updated_at")
    SP.write_delta(kpi, S.gold("kpi_station_daily"), mode="overwrite")
    print(f"[gold] kpi_station_daily: {kpi.count()} lignes")

    # --------------------------------------------------- cube analytique SQL
    fact.createOrReplaceTempView("fact_sessions")
    cube = spark.sql("""
        SELECT COALESCE(city, 'ALL') AS city,
               COALESCE(station_id, 'ALL') AS station_id,
               COALESCE(power_class, 'ALL') AS power_class,
               COALESCE(time_band, 'ALL') AS time_band,
               COALESCE(day_type, 'ALL') AS day_type,
               COUNT(*) AS sessions,
               ROUND(SUM(energy_kwh), 2) AS energy_kwh,
               ROUND(SUM(revenue_eur), 2) AS revenue_eur,
               ROUND(AVG(duration_min), 1) AS avg_duration_min,
               ROUND(AVG(energy_kwh), 2) AS avg_energy_kwh,
               ROUND(SUM(energy_kwh) / NULLIF(COUNT(*), 0), 2) AS energy_per_session
        FROM fact_sessions
        GROUP BY GROUPING SETS (
            (city, time_band, day_type),
            (city, power_class, day_type),
            (city, power_class, time_band, day_type),
            (city, station_id, power_class, time_band, day_type),
            (city, station_id, power_class, day_type),
            (city, station_id, time_band, day_type),
            (power_class, time_band, day_type)
        )
    """).withColumn("updated_at", now_col)
    SP.write_delta(cube, S.gold("cube_usage"), mode="overwrite")
    db.log_health(conn, "build_gold", "gold", "cube_usage", rows_in=cube.count(), rows_out=cube.count(),
                  status="OK", batch_id=batch_id, latency_ms=int((time.time() - t0) * 1000))
    print(f"[gold] cube_usage: {cube.count()} lignes")

    for name in ("dim_charge_point", "station_hourly_usage", "kpi_station_daily"):
        n = SP.read_delta(spark, S.gold(name)).count()
        db.log_health(conn, "build_gold", "gold", name, rows_in=n, rows_out=n,
                      status="OK", batch_id=batch_id, latency_ms=int((time.time() - t0) * 1000))
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
