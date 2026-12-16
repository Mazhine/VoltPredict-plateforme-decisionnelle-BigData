#!/usr/bin/env python3
"""Pipeline Spark Structured Streaming VoltPredict (volet speed, architecture Lambda).

4 requetes streaming dans une seule application :
  1. Kafka (ev.*)      -> bronze/events_raw        (Delta, append)
  2. Kafka (ops.* CDC) -> bronze/cdc_raw           (Delta, append)
  3. bronze/events_raw -> silver events + gold temps reel (Delta) + serving PostgreSQL
  4. bronze/cdc_raw    -> silver dimensions (MERGE) + serving PostgreSQL (upsert)

Garanties :
  - checkpoints Delta sur S3 (MinIO)
  - deduplication par event_id dans chaque micro-lot
  - quarantaine des evenements invalides
  - metriques de sante du pipeline dans serving.pipeline_health
"""
from __future__ import annotations

import os
import sys
import time
import uuid
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import SparkSession

import psycopg2
from psycopg2.extras import execute_values

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

CKPT_ROOT = f"{S.LAKEHOUSE_ROOT}/_checkpoints"

# ---------------------------------------------------------------------------
# Schemas JSON
# ---------------------------------------------------------------------------
STATUS_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("charge_point_id", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("power_kw", T.DoubleType()),
    T.StructField("connector", T.IntegerType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("source", T.StringType()),
])

SESSION_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("charge_point_id", T.StringType()),
    T.StructField("subscriber_key", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("energy_kwh", T.DoubleType()),
    T.StructField("duration_min", T.DoubleType()),
    T.StructField("tariff_id", T.StringType()),
    T.StructField("cost_eur", T.DoubleType()),
    T.StructField("status", T.StringType()),
])

CDC_COMMON = [
    T.StructField("__op", T.StringType()),
    T.StructField("__source_ts_ms", T.LongType()),
    T.StructField("__source_lsn", T.LongType()),
    T.StructField("__deleted", T.StringType()),
]
CDC_CP_SCHEMA = T.StructType([
    T.StructField("charge_point_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("power_kw", T.DoubleType()),
    T.StructField("connector_type", T.StringType()),
    T.StructField("firmware_version", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("is_active", T.BooleanType()),
    T.StructField("updated_at", T.StringType()),
] + CDC_COMMON)
CDC_TARIFF_SCHEMA = T.StructType([
    T.StructField("tariff_id", T.StringType()),
    T.StructField("power_class", T.StringType()),
    T.StructField("price_per_kwh", T.DoubleType()),
    T.StructField("session_fee_eur", T.DoubleType()),
    T.StructField("valid_from", T.LongType()),
    T.StructField("valid_to", T.LongType()),
    T.StructField("updated_at", T.StringType()),
] + CDC_COMMON)
CDC_MO_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("charge_point_id", T.StringType()),
    T.StructField("created_at", T.StringType()),
    T.StructField("closed_at", T.StringType()),
    T.StructField("fault_type", T.StringType()),
    T.StructField("priority", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("technician_code", T.StringType()),
    T.StructField("updated_at", T.StringType()),
] + CDC_COMMON)

STATUS_DOMAIN = ("AVAILABLE", "CHARGING", "FAULTED", "MAINTENANCE", "OFFLINE")
SESSION_EVENT_TYPES = ("SESSION_STARTED", "SESSION_ENDED", "SESSION_METER_UPDATED")


def power_class_expr(col):
    return (F.when(col <= 11.0, "SLOW").when(col <= 22.0, "SEMI")
             .when(col <= 50.0, "FAST").otherwise("HPC"))


def _pg_upsert(conn, table: str, columns: list[str], rows: list[tuple], key_cols: list[str],
               extra_where: str | None = None):
    if not rows:
        return 0
    cols = ", ".join(columns)
    updates = ", ".join([f"{c} = EXCLUDED.{c}" for c in columns if c not in key_cols])
    conflict = ", ".join(key_cols)
    sql = f"INSERT INTO serving.{table} ({cols}) VALUES %s ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
    if extra_where:
        sql += f" WHERE {extra_where}"
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=500)
    return len(rows)


# ---------------------------------------------------------------------------
# 1 & 2. Kafka -> Bronze
# ---------------------------------------------------------------------------
def start_bronze_kafka(spark, topics: list[str], target_path: str, ckpt_name: str, query_name: str):
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", S.KAFKA_BOOTSTRAP)
          .option("subscribe", ",".join(topics))
          .option("startingOffsets", "earliest")
          .option("failOnDataLoss", "false")
          .option("maxOffsetsPerTrigger", "5000")
          .load())
    out = df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw_value"),
        F.current_timestamp().alias("ingested_at"),
    )
    return (out.writeStream.format("delta")
            .option("checkpointLocation", f"{CKPT_ROOT}/{ckpt_name}")
            .trigger(processingTime="5 seconds")
            .queryName(query_name).outputMode("append")
            .start(target_path))


# ---------------------------------------------------------------------------
# 3. Bronze events -> Silver + Gold temps reel + PostgreSQL
# ---------------------------------------------------------------------------
def _append_delta(df, path: str):
    if df.limit(1).count() > 0:
        df.write.format("delta").mode("append").save(path)


def _merge_minute_delta(spark, agg_df):
    path = S.gold("realtime_kpi_minute")
    if not SP.table_exists(spark, path):
        agg_df.write.format("delta").mode("overwrite").save(path)
        return
    add_cols = ["events_total", "status_events", "session_started", "session_ended", "energy_kwh"]
    set_map = {c: f"t.{c} + s.{c}" for c in add_cols}
    set_map["updated_at"] = "s.updated_at"
    ins_map = {c: f"s.{c}" for c in agg_df.columns}
    DeltaTable.forPath(spark, path).alias("t").merge(agg_df.alias("s"), "t.minute_ts = s.minute_ts") \
        .whenMatchedUpdate(set=set_map).whenNotMatchedInsert(values=ins_map).execute()


def _upsert_status_delta(spark, latest_df):
    path = S.gold("charger_status_current")
    if not SP.table_exists(spark, path):
        latest_df.write.format("delta").mode("overwrite").save(path)
        return
    set_map = {c: f"s.{c}" for c in latest_df.columns if c != "charge_point_id"}
    ins_map = {c: f"s.{c}" for c in latest_df.columns}
    DeltaTable.forPath(spark, path).alias("t").merge(latest_df.alias("s"), "t.charge_point_id = s.charge_point_id") \
        .whenMatchedUpdate(condition="s.last_event_ts >= t.last_event_ts", set=set_map) \
        .whenNotMatchedInsert(values=ins_map).execute()


def process_events_batch(spark, batch_df, batch_id: int):
    t0 = time.time()
    batch_df = batch_df.persist()
    rows_in = batch_df.count()
    conn = db.get_conn()
    try:
        status_raw = batch_df.filter(F.col("kafka_topic") == S.TOPIC_CHARGER_STATUS).select(
            F.col("raw_value"), F.col("kafka_partition"), F.col("kafka_offset"),
            F.col("ingested_at").alias("bronze_ingested_at"),
            F.from_json("raw_value", STATUS_SCHEMA).alias("j"))
        status_ev = status_raw.select("j.*", "kafka_partition", "kafka_offset", "raw_value",
                                      "bronze_ingested_at") \
            .withColumn("event_ts", F.to_timestamp("ts")) \
            .withColumn("ingested_at", F.current_timestamp()) \
            .dropDuplicates(["event_id"])

        session_raw = batch_df.filter(F.col("kafka_topic") == S.TOPIC_SESSION_EVENTS).select(
            F.col("raw_value"), F.col("kafka_partition"), F.col("kafka_offset"),
            F.col("ingested_at").alias("bronze_ingested_at"),
            F.from_json("raw_value", SESSION_SCHEMA).alias("j"))
        session_ev = session_raw.select("j.*", "kafka_partition", "kafka_offset", "raw_value",
                                        "bronze_ingested_at") \
            .withColumn("event_ts", F.to_timestamp("ts")) \
            .withColumn("ingested_at", F.current_timestamp()) \
            .dropDuplicates(["event_id"])

        valid_status = (
            F.col("event_id").isNotNull() & F.col("charge_point_id").rlike(r"^CP-\d{4}$")
            & F.col("event_ts").isNotNull() & F.col("status").isin(*STATUS_DOMAIN))
        status_ok = status_ev.filter(valid_status)
        status_ko = status_ev.filter(~valid_status)
        valid_session = (
            F.col("event_id").isNotNull() & F.col("session_id").isNotNull()
            & F.col("charge_point_id").rlike(r"^CP-\d{4}$") & F.col("event_ts").isNotNull()
            & F.col("event_type").isin(*SESSION_EVENT_TYPES))
        session_ok = session_ev.filter(valid_session)
        session_ko = session_ev.filter(~valid_session)

        # ------ Silver (append)
        status_silver = status_ok.select(
            "event_id", "event_type", "charge_point_id", "status", "power_kw", "connector",
            "session_id", "event_ts", "source", "kafka_partition", "kafka_offset", "ingested_at")
        session_silver = session_ok.select(
            "event_id", "event_type", "session_id", "charge_point_id", "subscriber_key", "event_ts",
            "energy_kwh", "duration_min", "tariff_id", "cost_eur", "status",
            "kafka_partition", "kafka_offset", "ingested_at")
        n_status = status_silver.count()
        n_session = session_silver.count()
        _append_delta(status_silver, S.silver("charger_status_events"))
        _append_delta(session_silver, S.silver("session_events"))
        status_ko = status_ko.select("event_id", "charge_point_id", "status", "ts", "raw_value", "kafka_offset") \
            .withColumn("ingested_at", F.current_timestamp())
        session_ko = session_ko.select("event_id", "session_id", "charge_point_id", "event_type", "ts",
                                       "raw_value", "kafka_offset").withColumn("ingested_at", F.current_timestamp())
        _append_delta(status_ko, S.silver("quarantine_charger_status"))
        _append_delta(session_ko, S.silver("quarantine_session_events"))
        n_ko = status_ko.count() + session_ko.count()

        # ------ Gold temps reel : dernier etat par borne
        if n_status > 0:
            dims = SP.read_delta(spark, S.silver("dim_charge_points")) \
                .select("charge_point_id", F.col("station_id").alias("_dim_station"),
                        F.col("power_kw").alias("_dim_power"))
            w = Window.partitionBy("charge_point_id").orderBy(F.col("event_ts").desc(), F.col("kafka_offset").desc())
            latest = status_ok.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1) \
                .join(F.broadcast(dims), "charge_point_id", "left") \
                .select(
                    "charge_point_id",
                    F.col("_dim_station").alias("station_id"),
                    "status",
                    (F.col("status") == F.lit("AVAILABLE")).alias("is_available"),
                    F.coalesce(F.col("power_kw"), F.col("_dim_power")).alias("power_kw"),
                    F.col("event_ts").alias("last_event_ts"),
                    F.when(F.col("status") == F.lit("CHARGING"), F.col("session_id")).otherwise(F.lit(None))
                     .alias("active_session_id"),
                    F.current_timestamp().alias("updated_at"),
                ).cache()
            _upsert_status_delta(spark, latest)

            latest_rows = [
                (r["charge_point_id"], r["station_id"], r["status"], r["is_available"], r["power_kw"],
                 r["last_event_ts"], r["active_session_id"], r["updated_at"])
                for r in latest.collect()
            ]
            _pg_upsert(
                conn, "realtime_charger_status",
                ["charge_point_id", "station_id", "status", "is_available", "power_kw",
                 "last_event_ts", "active_session_id", "updated_at"],
                latest_rows, ["charge_point_id"],
                extra_where="EXCLUDED.last_event_ts >= serving.realtime_charger_status.last_event_ts",
            )
            latest.unpersist()

        # ------ Gold temps reel : metriques par minute (ajout additif)
        minute_agg = None
        if n_status > 0 or n_session > 0:
            status_agg = status_ok.groupBy(F.date_trunc("minute", F.col("event_ts")).alias("minute_ts")) \
                .agg(F.count("*").alias("status_events"))
            session_agg = session_ok.groupBy(F.date_trunc("minute", F.col("event_ts")).alias("minute_ts")) \
                .agg(
                    F.sum(F.when(F.col("event_type") == "SESSION_STARTED", 1).otherwise(0)).alias("session_started"),
                    F.sum(F.when(F.col("event_type") == "SESSION_ENDED", 1).otherwise(0)).alias("session_ended"),
                    F.round(F.sum(F.when(F.col("event_type") == "SESSION_ENDED",
                                         F.coalesce(F.col("energy_kwh"), F.lit(0.0))).otherwise(F.lit(0.0))), 3)
                     .alias("energy_kwh"),
                )
            minute_agg = status_agg.join(session_agg, "minute_ts", "full_outer") \
                .fillna({"status_events": 0, "session_started": 0, "session_ended": 0, "energy_kwh": 0.0}) \
                .withColumn("status_events", F.col("status_events").cast("int")) \
                .withColumn("session_started", F.col("session_started").cast("int")) \
                .withColumn("session_ended", F.col("session_ended").cast("int")) \
                .withColumn("events_total", (F.col("status_events") + F.col("session_started") + F.col("session_ended")).cast("int")) \
                .withColumn("updated_at", F.current_timestamp()) \
                .select("minute_ts", "events_total", "status_events", "session_started", "session_ended",
                        "energy_kwh", "updated_at").cache()
            if minute_agg.count() > 0:
                _merge_minute_delta(spark, minute_agg)
                kpi_rows = [
                    (r["minute_ts"], r["events_total"], r["status_events"], r["session_started"],
                     r["session_ended"], r["energy_kwh"], r["updated_at"])
                    for r in minute_agg.collect()
                ]
                with conn.cursor() as cur:
                    execute_values(cur, """
                        INSERT INTO serving.realtime_kpi_minute
                            (minute_ts, events_total, status_events, session_started, session_ended, energy_kwh, updated_at)
                        VALUES %s
                        ON CONFLICT (minute_ts) DO UPDATE SET
                            events_total = serving.realtime_kpi_minute.events_total + EXCLUDED.events_total,
                            status_events = serving.realtime_kpi_minute.status_events + EXCLUDED.status_events,
                            session_started = serving.realtime_kpi_minute.session_started + EXCLUDED.session_started,
                            session_ended = serving.realtime_kpi_minute.session_ended + EXCLUDED.session_ended,
                            energy_kwh = ROUND((serving.realtime_kpi_minute.energy_kwh + EXCLUDED.energy_kwh)::numeric, 3),
                            updated_at = EXCLUDED.updated_at
                    """, kpi_rows, page_size=500)
                minute_agg.unpersist()

        db.log_health(conn, "streaming_events", "gold", "realtime_events",
                      rows_in=rows_in, rows_out=n_status + n_session, rows_rejected=n_ko,
                      latency_ms=int((time.time() - t0) * 1000), status="OK", batch_id=str(batch_id),
                      details={"status_events": n_status, "session_events": n_session})
    except Exception as exc:  # noqa: BLE001
        try:
            db.log_health(conn, "streaming_events", "gold", "realtime_events", rows_in=rows_in,
                          status="ERROR", batch_id=str(batch_id), details={"error": str(exc)[:500]})
        except Exception:  # noqa: BLE001
            pass
        raise
    finally:
        batch_df.unpersist()
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


# ---------------------------------------------------------------------------
# 4. Bronze CDC -> Silver dimensions (MERGE) + PostgreSQL
# ---------------------------------------------------------------------------
def _latest_cdc(df, pk: str):
    w = Window.partitionBy(pk).orderBy(F.col("__source_lsn").desc_nulls_last(),
                                       F.col("kafka_offset").desc())
    return df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")


def process_cdc_batch(spark, batch_df, batch_id: int):
    t0 = time.time()
    batch_df = batch_df.persist()
    rows_in = batch_df.count()
    conn = db.get_conn()
    try:
        # ---------------- charge_points ----------------
        cp_raw = batch_df.filter(F.col("kafka_topic") == S.TOPIC_CDC_CHARGE_POINTS).select(
            F.from_json("raw_value", CDC_CP_SCHEMA).alias("j"), "kafka_offset")
        cp = cp_raw.select("j.*", "kafka_offset").filter(F.col("charge_point_id").isNotNull())
        if cp.count() > 0:
            cp = _latest_cdc(cp, "charge_point_id").cache()
            cp_src = cp.select(
                "charge_point_id", "station_id", F.col("power_kw").cast("double").alias("power_kw"),
                "connector_type", "firmware_version", "status",
                F.coalesce(F.col("is_active"), F.lit(True)).alias("is_active"),
                F.coalesce(F.to_timestamp("updated_at"), F.current_timestamp()).alias("updated_at"),
                F.coalesce(F.col("__deleted"), F.lit("false")).alias("__deleted"),
            )
            SP.upsert_delta(spark, cp_src, S.silver("dim_charge_points"), "charge_point_id",
                            delete_col="__deleted")
            rows = cp_src.collect()
            live = [r for r in rows if str(r["__deleted"]).lower() != "true"]
            deleted = [r["charge_point_id"] for r in rows if str(r["__deleted"]).lower() == "true"]
            _pg_upsert(
                conn, "dim_charge_point",
                ["charge_point_id", "station_id", "power_kw", "power_class", "connector_type",
                 "firmware_version", "status", "is_active", "updated_at"],
                [(r["charge_point_id"], r["station_id"], r["power_kw"],
                  ("SLOW" if (r["power_kw"] or 0) <= 11 else "SEMI" if (r["power_kw"] or 0) <= 22
                   else "FAST" if (r["power_kw"] or 0) <= 50 else "HPC"),
                  r["connector_type"], r["firmware_version"], r["status"],
                  bool(r["is_active"]) if r["is_active"] is not None else True,
                  r["updated_at"]) for r in live],
                ["charge_point_id"],
            )
            if deleted:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM serving.dim_charge_point WHERE charge_point_id = ANY(%s)", (deleted,))
            cp.unpersist()

        # ---------------- tariffs ----------------
        tf_raw = batch_df.filter(F.col("kafka_topic") == S.TOPIC_CDC_TARIFFS).select(
            F.from_json("raw_value", CDC_TARIFF_SCHEMA).alias("j"), "kafka_offset")
        tf = tf_raw.select("j.*", "kafka_offset").filter(F.col("tariff_id").isNotNull())
        if tf.count() > 0:
            tf = _latest_cdc(tf, "tariff_id").cache()

            # Debezium JsonConverter (schemas disabled) : DATE = jours depuis epoch (entier)
            tf_src = tf.select(
                "tariff_id", "power_class", F.col("price_per_kwh").cast("double").alias("price_per_kwh"),
                F.col("session_fee_eur").cast("double").alias("session_fee_eur"),
                F.date_add(F.lit("1970-01-01").cast("date"), F.col("valid_from").cast("int")).alias("valid_from"),
                F.date_add(F.lit("1970-01-01").cast("date"), F.col("valid_to").cast("int")).alias("valid_to"),
                F.coalesce(F.to_timestamp("updated_at"), F.current_timestamp()).alias("updated_at"),
                F.coalesce(F.col("__deleted"), F.lit("false")).alias("__deleted"),
            )
            SP.upsert_delta(spark, tf_src, S.silver("dim_tariffs"), "tariff_id", delete_col="__deleted")
            trows = tf_src.collect()
            live = [r for r in trows if str(r["__deleted"]).lower() != "true"]
            deleted = [r["tariff_id"] for r in trows if str(r["__deleted"]).lower() == "true"]
            _pg_upsert(
                conn, "dim_tariff",
                ["tariff_id", "power_class", "price_per_kwh", "session_fee_eur", "valid_from",
                 "valid_to", "updated_at"],
                [(r["tariff_id"], r["power_class"], r["price_per_kwh"], r["session_fee_eur"],
                  r["valid_from"], r["valid_to"], r["updated_at"]) for r in live],
                ["tariff_id"],
            )
            if deleted:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM serving.dim_tariff WHERE tariff_id = ANY(%s)", (deleted,))
            tf.unpersist()

        # ---------------- maintenance_orders ----------------
        mo_raw = batch_df.filter(F.col("kafka_topic") == S.TOPIC_CDC_MAINTENANCE).select(
            F.from_json("raw_value", CDC_MO_SCHEMA).alias("j"), "kafka_offset")
        mo = mo_raw.select("j.*", "kafka_offset").filter(F.col("order_id").isNotNull())
        if mo.count() > 0:
            mo = _latest_cdc(mo, "order_id").cache()
            mo_src = mo.select(
                "order_id", "charge_point_id",
                F.to_timestamp("created_at").alias("created_at"),
                F.to_timestamp("closed_at").alias("closed_at"),
                "fault_type", "priority", "status", "technician_code",
                F.coalesce(F.to_timestamp("updated_at"), F.current_timestamp()).alias("updated_at"),
                F.coalesce(F.col("__deleted"), F.lit("false")).alias("__deleted"),
            )
            SP.upsert_delta(spark, mo_src, S.silver("maintenance_orders"), "order_id", delete_col="__deleted")
            mo.unpersist()

        db.log_health(conn, "streaming_cdc", "silver", "cdc_dimensions", rows_in=rows_in, rows_out=rows_in,
                      latency_ms=int((time.time() - t0) * 1000), status="OK", batch_id=str(batch_id))
    except Exception as exc:  # noqa: BLE001
        try:
            db.log_health(conn, "streaming_cdc", "silver", "cdc_dimensions", rows_in=rows_in,
                          status="ERROR", batch_id=str(batch_id), details={"error": str(exc)[:500]})
        except Exception:  # noqa: BLE001
            pass
        raise
    finally:
        batch_df.unpersist()
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


# ---------------------------------------------------------------------------
# Demarrage
# ---------------------------------------------------------------------------
def _ensure_stream_tables(spark):
    """Cree les tables Silver 'events' vides si necessaire (pour GX / dashboards)."""
    for path, schema in [
        (S.silver("charger_status_events"), T.StructType([
            T.StructField("event_id", T.StringType()), T.StructField("event_type", T.StringType()),
            T.StructField("charge_point_id", T.StringType()), T.StructField("status", T.StringType()),
            T.StructField("power_kw", T.DoubleType()), T.StructField("connector", T.IntegerType()),
            T.StructField("session_id", T.StringType()), T.StructField("event_ts", T.TimestampType()),
            T.StructField("source", T.StringType()), T.StructField("kafka_partition", T.IntegerType()),
            T.StructField("kafka_offset", T.LongType()), T.StructField("ingested_at", T.TimestampType())])),
        (S.silver("session_events"), T.StructType([
            T.StructField("event_id", T.StringType()), T.StructField("event_type", T.StringType()),
            T.StructField("session_id", T.StringType()), T.StructField("charge_point_id", T.StringType()),
            T.StructField("subscriber_key", T.StringType()), T.StructField("event_ts", T.TimestampType()),
            T.StructField("energy_kwh", T.DoubleType()), T.StructField("duration_min", T.DoubleType()),
            T.StructField("tariff_id", T.StringType()), T.StructField("cost_eur", T.DoubleType()),
            T.StructField("status", T.StringType()), T.StructField("kafka_partition", T.IntegerType()),
            T.StructField("kafka_offset", T.LongType()), T.StructField("ingested_at", T.TimestampType())])),
        (S.silver("maintenance_orders"), T.StructType([
            T.StructField("order_id", T.StringType()), T.StructField("charge_point_id", T.StringType()),
            T.StructField("created_at", T.TimestampType()), T.StructField("closed_at", T.TimestampType()),
            T.StructField("fault_type", T.StringType()), T.StructField("priority", T.StringType()),
            T.StructField("status", T.StringType()), T.StructField("technician_code", T.StringType()),
            T.StructField("updated_at", T.TimestampType())])),
    ]:
        if not SP.table_exists(spark, path):
            spark.createDataFrame([], schema).write.format("delta").mode("overwrite").save(path)


def _ensure_bronze_tables(spark):
    """Cree les tables Bronze d'accueil du flux si elles n'existent pas encore.

    Sans donnee ecrite, un repertoire Delta n'a pas de schema et la lecture
    `readStream.format("delta")` echoue (DELTA_SCHEMA_NOT_SET) tant que Kafka
    n'a rien livre. On initialise donc le schema d'accueil explicitement.
    """
    schema = T.StructType([
        T.StructField("kafka_topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("kafka_timestamp", T.TimestampType()),
        T.StructField("key", T.StringType()),
        T.StructField("raw_value", T.StringType()),
        T.StructField("ingested_at", T.TimestampType()),
    ])
    for path in (S.bronze("events_raw"), S.bronze("cdc_raw")):
        if not SP.table_exists(spark, path):
            spark.createDataFrame([], schema).write.format("delta").mode("overwrite").save(path)


def main():
    spark = SP.get_spark("voltpredict-streaming", shuffle_partitions=4, driver_memory="2g")
    _ensure_stream_tables(spark)
    _ensure_bronze_tables(spark)

    q1 = start_bronze_kafka(spark, S.EV_TOPICS, S.bronze("events_raw"), "bronze_events", "bronze_events")
    q2 = start_bronze_kafka(spark, S.CDC_TOPICS, S.bronze("cdc_raw"), "bronze_cdc", "bronze_cdc")
    print("[streaming] requetes Bronze Kafka demarrees", flush=True)

    events_src = (spark.readStream.format("delta")
                  .option("maxFilesPerTrigger", 50)
                  .load(S.bronze("events_raw")))
    q3 = (events_src.writeStream
          .foreachBatch(lambda df, bid: process_events_batch(spark, df, bid))
          .option("checkpointLocation", f"{CKPT_ROOT}/transform_events")
          .trigger(processingTime="8 seconds")
          .queryName("transform_events")
          .start())

    cdc_src = (spark.readStream.format("delta")
               .option("maxFilesPerTrigger", 50)
               .load(S.bronze("cdc_raw")))
    q4 = (cdc_src.writeStream
          .foreachBatch(lambda df, bid: process_cdc_batch(spark, df, bid))
          .option("checkpointLocation", f"{CKPT_ROOT}/transform_cdc")
          .trigger(processingTime="8 seconds")
          .queryName("transform_cdc")
          .start())
    print("[streaming] requetes Silver/Gold demarrees - pipeline en ecoute", flush=True)

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    for q in (q1, q2, q3, q4):
        try:
            q.stop()
        except Exception:  # noqa: BLE001
            pass


if __name__ == "__main__":
    main()
