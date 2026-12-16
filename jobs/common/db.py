"""Acces PostgreSQL (schema serving / governance) pour les jobs Spark."""
from __future__ import annotations

import datetime as dt
import json
import math
import os
import sys

import psycopg2
from psycopg2.extras import Json, execute_values

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402


def get_conn(dbname: str | None = None):
    conn = psycopg2.connect(
        host=S.PG_HOST, port=S.PG_PORT, user=S.PG_USER, password=S.PG_PASSWORD,
        dbname=dbname or S.SERVING_DB,
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'Europe/Paris'")
    return conn


def _clean_value(v):
    """Convertit les types numpy/pandas/Spark en types Python compatibles psycopg2."""
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        return v
    if isinstance(v, (int, str, bool, dt.datetime, dt.date)):
        return v
    if hasattr(v, "item") and not isinstance(v, (bytes, bytearray)):
        try:
            v = v.item()
            if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                return None
            return v
        except Exception:  # noqa: BLE001
            pass
    if hasattr(v, "to_pydatetime"):
        return v.to_pydatetime()
    if isinstance(v, (list, tuple)):
        return [_clean_value(x) for x in v]
    if isinstance(v, dict):
        return {k: _clean_value(x) for k, x in v.items()}
    return str(v)


def replace_rows(conn, schema: str, table: str, columns: list[str], rows: list[tuple],
                 page_size: int = 5000):
    """Remplace tout le contenu d'une table (DELETE + INSERT) dans une transaction."""
    cols = ", ".join(columns)
    sql = f"INSERT INTO {schema}.{table} ({cols}) VALUES %s"
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {schema}.{table}")
        if rows:
            execute_values(cur, sql, rows, page_size=page_size)


def export_df_to_pg(conn, df, schema: str, table: str, columns: list[str] | None = None,
                    mode: str = "replace", page_size: int = 3000) -> int:
    """Exporte un DataFrame Spark vers Postgres via toLocalIterator (pas de collect massif)."""
    columns = columns or df.columns
    sel = df.select(*columns)
    cols_sql = ", ".join(columns)
    insert_sql = f"INSERT INTO {schema}.{table} ({cols_sql}) VALUES %s"
    if mode == "replace":
        with conn.cursor() as cur:
            cur.execute(f"DELETE FROM {schema}.{table}")
    total = 0
    batch: list[tuple] = []
    for row in sel.toLocalIterator():
        batch.append(tuple(_clean_value(v) for v in row))
        if len(batch) >= page_size:
            with conn.cursor() as cur:
                execute_values(cur, insert_sql, batch, page_size=page_size)
            total += len(batch)
            batch = []
    if batch:
        with conn.cursor() as cur:
            execute_values(cur, insert_sql, batch, page_size=page_size)
        total += len(batch)
    return total


def log_health(conn, component: str, layer: str, table_name: str, rows_in: int = 0,
               rows_out: int = 0, rows_rejected: int = 0, latency_ms: int = 0,
               status: str = "OK", batch_id: str | None = None, details: dict | None = None):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO serving.pipeline_health
                (recorded_at, component, layer, table_name, batch_id, rows_in, rows_out,
                 rows_rejected, latency_ms, status, details)
            VALUES (NOW(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (component, layer, table_name, batch_id, int(rows_in or 0), int(rows_out or 0),
              int(rows_rejected or 0), int(latency_ms or 0), status, Json(details or {})))
