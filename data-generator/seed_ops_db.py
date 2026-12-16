#!/usr/bin/env python3
"""Initialise la base operationnelle Postgres `ops` (source des flux CDC Debezium).

Idempotent : ne fait rien si les tables sont deja peuplees (sauf --force).
Les identites des abonnes restent dans `ops.subscribers` : elles ne sont
jamais ingerees dans le lakehouse (minimisation RGPD).
"""
from __future__ import annotations

import argparse
import os
import time

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_USER = os.getenv("POSTGRES_USER", "voltpredict")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "voltpredict")
OPS_DB = os.getenv("OPS_DB", "ops")


def connect(retries: int = 30, delay: float = 2.0):
    last = None
    for _ in range(retries):
        try:
            return psycopg2.connect(host=PG_HOST, port=PG_PORT, user=PG_USER,
                                    password=PG_PASSWORD, dbname=OPS_DB)
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(delay)
    raise RuntimeError(f"Postgres ops indisponible: {last}")


def seed(data_dir: str, force: bool = False) -> dict:
    data_dir = os.path.abspath(data_dir)
    stations = pd.read_csv(os.path.join(data_dir, "stations.csv"))
    cps = pd.read_csv(os.path.join(data_dir, "charge_points.csv"))
    tariffs = pd.read_csv(os.path.join(data_dir, "tariffs.csv"))
    subscribers = pd.read_csv(os.path.join(data_dir, "seed", "subscribers.csv"))

    conn = connect()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM stations")
            existing = cur.fetchone()[0]
            if existing > 0 and not force:
                return {"status": "already_seeded", "stations": existing}
            cur.execute("TRUNCATE maintenance_orders, tariffs, subscribers, charge_points, stations CASCADE")

            execute_values(cur, """
                INSERT INTO stations (station_id, name, city, address, latitude, longitude, station_type, opening_year)
                VALUES %s
            """, [tuple(r) for r in stations[["station_id", "name", "city", "address", "latitude",
                                               "longitude", "station_type", "opening_year"]].itertuples(index=False, name=None)])

            # Insertion des bornes (updated_at calcule cote base)
            cp_rows = [(r.charge_point_id, r.station_id, float(r.power_kw), r.connector_type,
                        r.firmware_version, "AVAILABLE", bool(r.is_active))
                       for r in cps.itertuples(index=False)]
            execute_values(cur, """
                INSERT INTO charge_points (charge_point_id, station_id, power_kw, connector_type,
                                           firmware_version, status, is_active, updated_at)
                VALUES %s
            """, cp_rows, template="(%s, %s, %s, %s, %s, %s, %s, NOW())")

            execute_values(cur, """
                INSERT INTO tariffs (tariff_id, power_class, price_per_kwh, session_fee_eur,
                                     valid_from, valid_to, updated_at)
                VALUES %s
            """, [(r.tariff_id, r.power_class, float(r.price_per_kwh), float(r.session_fee_eur),
                   r.valid_from, r.valid_to) for r in tariffs.itertuples(index=False)],
                template="(%s, %s, %s, %s, %s, %s, NOW())")

            # Abonnes : seuls le nom/email/immatriculation sont fictifs, la cle est pseudonymisee
            sub_rows = list(subscribers[["subscriber_key", "full_name", "email", "plate_number"]]
                            .itertuples(index=False, name=None))
            execute_values(cur, """
                INSERT INTO subscribers (subscriber_key, full_name, email, plate_number)
                VALUES %s
            """, sub_rows, page_size=5000)

        conn.commit()
        return {"status": "seeded", "stations": len(stations), "charge_points": len(cps),
                "tariffs": len(tariffs), "subscribers": len(subscribers)}
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=os.path.join(os.path.dirname(__file__), "..", "data", "batch"))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    print(seed(args.data_dir, args.force))
