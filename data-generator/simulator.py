#!/usr/bin/env python3
"""Simulateur temps reel du reseau de bornes VoltPredict.

1. Rejoue les evenements des dernieres heures (replay_events.jsonl) dans Kafka :
   ces evenements correspondent a des sessions deja presentes dans l'historique
   batch -> ils alimentent la reconciliation Lambda batch/speed.
2. Simule ensuite la vie du reseau en accelere (SIM_SPEED_FACTOR, defaut x60) :
   - etats OCPP des bornes (heartbeats, transitions AVAILABLE/CHARGING/FAULTED)
   - sessions de recharge (debut, metering intermediaire, fin) -> topic ev.session_events
   - pannes + ordres de maintenance -> tables ops (captes en CDC par Debezium)
"""
from __future__ import annotations

import json
import math
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta

import numpy as np
import psycopg2
from confluent_kafka import Producer

PROJECT_ROOT = os.getenv("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DATA_DIR = os.getenv("DATA_DIR", os.path.join(PROJECT_ROOT, "data", "batch"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
SPEED_FACTOR = float(os.getenv("SIM_SPEED_FACTOR", "60"))
HEARTBEAT_MINUTES = int(os.getenv("SIM_HEARTBEAT_MINUTES", "15"))
FAULT_RATE_PER_POINT_DAY = float(os.getenv("SIM_FAULT_RATE_PER_POINT_DAY", "0.004"))
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "540"))

PG = dict(host=os.getenv("POSTGRES_HOST", "postgres"), port=int(os.getenv("POSTGRES_PORT", "5432")),
          user=os.getenv("POSTGRES_USER", "voltpredict"), password=os.getenv("POSTGRES_PASSWORD", "voltpredict"),
          dbname=os.getenv("OPS_DB", "ops"))

POWER_INFO = {
    7.4: ("SLOW", "T-SLOW", 0.29, 0.00, 0.85, 85.0),
    11.0: ("SLOW", "T-SLOW", 0.29, 0.00, 0.85, 70.0),
    22.0: ("SEMI", "T-SEMI", 0.39, 0.50, 0.75, 55.0),
    50.0: ("FAST", "T-FAST", 0.49, 1.00, 0.55, 35.0),
    150.0: ("HPC", "T-HPC", 0.59, 2.00, 0.40, 25.0),
}
STATION_WEIGHTS = {"urban": 1.0, "retail": 1.25, "parking": 0.8, "highway": 1.5, "workplace": 0.9}
HOUR_WEIGHTS = np.array([0.3, 0.2, 0.2, 0.2, 0.2, 0.3, 0.6, 1.1, 1.5, 1.2, 1.1, 1.1, 1.2, 1.1, 1.1, 1.2,
                         1.3, 1.5, 1.6, 1.4, 1.1, 0.9, 0.8, 0.5], dtype=float)
HOUR_WEIGHTS = HOUR_WEIGHTS / HOUR_WEIGHTS.mean() / 24.0 * 24.0 / 1.0  # moyenne = 1.0
HOUR_FACTOR = HOUR_WEIGHTS / HOUR_WEIGHTS.mean()
FAULT_TYPES = ["HARDWARE", "CONNECTOR", "SOFTWARE", "PAYMENT", "MAINTENANCE"]

_running = True


def _stop(*_args):
    global _running
    _running = False


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def connect_db():
    for _ in range(30):
        try:
            conn = psycopg2.connect(**PG)
            conn.autocommit = True
            return conn
        except Exception:  # noqa: BLE001
            time.sleep(2)
    raise RuntimeError("Connexion Postgres ops impossible")


def load_reference(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT cp.charge_point_id, cp.station_id, cp.power_kw, s.station_type
            FROM charge_points cp JOIN stations s ON s.station_id = cp.station_id
            WHERE cp.is_active = TRUE
        """)
        cps = cur.fetchall()
        cur.execute("SELECT subscriber_key FROM subscribers LIMIT 5000")
        subs = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT tariff_id, power_class FROM tariffs")
        tariffs = dict(cur.fetchall())
    points = {}
    for cp_id, station_id, power_kw, station_type in cps:
        power_kw = float(power_kw)
        pclass = POWER_INFO.get(power_kw, POWER_INFO[22.0])[0]
        points[cp_id] = {
            "cp": cp_id, "station_id": station_id, "power_kw": power_kw, "power_class": pclass,
            "station_type": station_type,
            "weight": STATION_WEIGHTS.get(station_type, 1.0) * (1.2 if power_kw >= 50 else 1.0),
            "status": "AVAILABLE", "session_id": None,
            "next_hb": random.uniform(0, HEARTBEAT_MINUTES * 60),
        }
    return points, subs, tariffs


def main():
    random.seed(2026)
    rng = np.random.default_rng(2026)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    meta_path = os.path.join(DATA_DIR, "meta.json")
    meta = {}
    if os.path.exists(meta_path):
        with open(meta_path, encoding="utf-8") as f:
            meta = json.load(f)
    sim_now = datetime.fromisoformat(meta.get("now", datetime.now().replace(microsecond=0).isoformat()))
    replay_path = os.path.join(DATA_DIR, "replay_events.jsonl")
    history_seconds = HISTORY_DAYS * 86400.0
    total_sessions = meta.get("counts", {}).get("sessions_clean", 650000)
    lambda_per_sec = total_sessions / history_seconds

    print(f"[simulator] demarrage - horloge simulee {sim_now} - vitesse x{SPEED_FACTOR}", flush=True)
    conn = connect_db()
    points, subscribers, tariffs = load_reference(conn)
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 5, "acks": "1"})

    def emit(topic: str, key: str, event: dict):
        producer.produce(topic, key=key, value=json.dumps(event))

    def update_cp_db(cp_id: str, status: str, ts: datetime):
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE charge_points SET status=%s, updated_at=%s WHERE charge_point_id=%s",
                            (status, ts.strftime("%Y-%m-%d %H:%M:%S"), cp_id))
        except Exception as exc:  # noqa: BLE001
            print(f"[simulator] warning update charge_point {cp_id}: {exc}", flush=True)

    # ------------------------------------------------------------------ replay
    produced_replay = 0
    if os.path.exists(replay_path):
        with open(replay_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                emit(item["topic"], item["key"], item["event"])
                produced_replay += 1
        producer.flush()
        print(f"[simulator] replay: {produced_replay} evenements publies dans Kafka", flush=True)

    # ------------------------------------------------------------------ live
    # Le temps simule (sim_now) avance en accelere (x60) pour faire vivre le
    # reseau rapidement, mais les evenements emis portent l'horodatage reel
    # (ts_now = heure courante) : les dashboards temps reel et le watchdog de
    # fraicheur raisonnent sur l'heure murale. Le rejeu historique ci-dessus
    # garde, lui, ses horodatages d'origine (fenetre de reconciliation).
    sim_now = datetime.now().replace(microsecond=0)
    active: dict[str, dict] = {}     # session_id -> session
    faults: dict[str, dict] = {}     # cp -> fault
    point_order = list(points.keys())
    point_weights = np.array([points[c]["weight"] for c in point_order], dtype=float)
    point_weights = point_weights / point_weights.sum()

    last_real = time.time()
    last_log = time.time()
    n_live_sessions = 0
    n_events = 0
    n_faults = 0
    tick = 0.25

    while _running:
        time.sleep(tick)
        now_real = time.time()
        dt_real = min(now_real - last_real, 2.0)
        last_real = now_real
        sim_step = dt_real * SPEED_FACTOR
        sim_now = sim_now + timedelta(seconds=sim_step)
        ts_now = iso(datetime.now().replace(microsecond=0))

        # ---- 1) fins de session
        for sid in list(active.keys()):
            s = active[sid]
            if sim_now >= s["end_ts"]:
                actual_dur = max(5.0, (s["end_ts"] - s["start_ts"]).total_seconds() / 60.0)
                if s["interrupted"]:
                    actual_dur = max(5.0, round(actual_dur * 0.6, 1))
                energy = s["power_kw"] * s["load"] * actual_dur / 60.0
                energy = round(min(energy, s["power_kw"] * actual_dur / 60.0), 2)
                cost = round(energy * s["price"] + s["fee"], 2)
                status = "INTERRUPTED" if s["interrupted"] else "COMPLETED"
                emit("ev.session_events", s["cp"], {
                    "event_id": str(uuid.uuid4()), "event_type": "SESSION_ENDED", "session_id": sid,
                    "charge_point_id": s["cp"], "subscriber_key": s["sub"], "ts": ts_now,
                    "energy_kwh": energy, "duration_min": actual_dur, "tariff_id": s["tariff_id"],
                    "cost_eur": cost, "status": status,
                })
                emit("ev.charger_status", s["cp"], {
                    "event_id": str(uuid.uuid4()), "event_type": "STATUS_CHANGED",
                    "charge_point_id": s["cp"], "status": "AVAILABLE", "power_kw": s["power_kw"],
                    "connector": 1, "session_id": sid, "ts": ts_now, "source": "simulator",
                })
                points[s["cp"]]["status"] = "AVAILABLE"
                points[s["cp"]]["session_id"] = None
                update_cp_db(s["cp"], "AVAILABLE", sim_now)
                del active[sid]
                n_events += 2
                continue
            if not s["meter_sent"] and sim_now >= s["start_ts"] + (s["end_ts"] - s["start_ts"]) / 2:
                partial_dur = (sim_now - s["start_ts"]).total_seconds() / 60.0
                emit("ev.session_events", s["cp"], {
                    "event_id": str(uuid.uuid4()), "event_type": "SESSION_METER_UPDATED", "session_id": sid,
                    "charge_point_id": s["cp"], "subscriber_key": s["sub"], "ts": ts_now,
                    "energy_kwh": round(s["power_kw"] * s["load"] * partial_dur / 60.0, 2),
                    "duration_min": round(partial_dur, 1), "tariff_id": s["tariff_id"],
                    "cost_eur": 0.0, "status": "CHARGING",
                })
                s["meter_sent"] = True
                n_events += 1

        # ---- 2) fins de panne
        for cp in list(faults.keys()):
            f = faults[cp]
            if sim_now >= f["end_ts"]:
                emit("ev.charger_status", cp, {
                    "event_id": str(uuid.uuid4()), "event_type": "STATUS_CHANGED", "charge_point_id": cp,
                    "status": "AVAILABLE", "power_kw": points[cp]["power_kw"], "connector": 1,
                    "session_id": None, "ts": ts_now, "source": "simulator",
                })
                points[cp]["status"] = "AVAILABLE"
                update_cp_db(cp, "AVAILABLE", sim_now)
                try:
                    with conn.cursor() as cur:
                        cur.execute("UPDATE maintenance_orders SET status='CLOSED', closed_at=%s, updated_at=%s WHERE order_id=%s",
                                    (ts_now, ts_now, f["order_id"]))
                except Exception as exc:  # noqa: BLE001
                    print(f"[simulator] warning close order: {exc}", flush=True)
                del faults[cp]
                n_events += 1

        # ---- 3) nouvelles sessions
        hour = sim_now.hour
        factor = float(HOUR_FACTOR[hour]) * (1.1 if sim_now.weekday() >= 5 else 1.0)
        expected = lambda_per_sec * factor * sim_step
        n_new = int(rng.poisson(min(expected, 50)))
        available = [c for c in point_order if points[c]["status"] == "AVAILABLE" and c not in faults]
        for _ in range(n_new):
            if not available:
                break
            # tirage pondere parmi les bornes disponibles
            avail_w = np.array([points[c]["weight"] for c in available], dtype=float)
            avail_w = avail_w / avail_w.sum()
            cp = available.pop(int(rng.choice(len(available), p=avail_w)))
            info = points[cp]
            pclass, tariff_id, price, fee, load, base_dur = POWER_INFO.get(
                info["power_kw"], POWER_INFO[22.0])
            sigma = 0.55
            mu = math.log(base_dur) - 0.5 * sigma * sigma
            dur = float(np.clip(rng.lognormal(mu, sigma), 5.0, 300.0))
            if hour >= 22 or hour < 6:
                dur *= 0.8
            dur = max(5.0, round(dur, 1))
            interrupted = bool(rng.random() < 0.06)
            sid = "S-LIVE-" + uuid.uuid4().hex[:10]
            sub = random.choice(subscribers) if subscribers else f"sub_{random.randrange(10**9):012x}"
            s = {
                "cp": cp, "station_id": info["station_id"], "power_kw": info["power_kw"],
                "tariff_id": tariff_id or tariffs.get(pclass, f"T-{pclass}"), "price": price, "fee": fee,
                "load": load * float(rng.lognormal(0.0, 0.12)), "sub": sub, "interrupted": interrupted,
                "start_ts": sim_now, "end_ts": sim_now + timedelta(seconds=dur * 60.0),
                "meter_sent": False,
            }
            active[sid] = s
            points[cp]["status"] = "CHARGING"
            points[cp]["session_id"] = sid
            emit("ev.session_events", cp, {
                "event_id": str(uuid.uuid4()), "event_type": "SESSION_STARTED", "session_id": sid,
                "charge_point_id": cp, "subscriber_key": sub, "ts": ts_now, "energy_kwh": 0.0,
                "duration_min": 0.0, "tariff_id": s["tariff_id"], "cost_eur": 0.0, "status": "CHARGING",
            })
            emit("ev.charger_status", cp, {
                "event_id": str(uuid.uuid4()), "event_type": "STATUS_CHANGED", "charge_point_id": cp,
                "status": "CHARGING", "power_kw": info["power_kw"], "connector": 1, "session_id": sid,
                "ts": ts_now, "source": "simulator",
            })
            update_cp_db(cp, "CHARGING", sim_now)
            n_live_sessions += 1
            n_events += 2

        # ---- 4) nouvelles pannes
        exp_faults = FAULT_RATE_PER_POINT_DAY * len(points) * sim_step / 86400.0
        n_new_faults = int(rng.poisson(max(exp_faults, 0.0)))
        for _ in range(n_new_faults):
            candidates = [c for c in point_order if points[c]["status"] == "AVAILABLE" and c not in faults]
            if not candidates:
                break
            cp = random.choice(candidates)
            dur_h = float(np.clip(rng.exponential(2.5), 0.5, 8.0))
            ft = random.choices(FAULT_TYPES, weights=[0.35, 0.25, 0.15, 0.10, 0.15])[0]
            order_id = "MO-LIVE-" + uuid.uuid4().hex[:8]
            faults[cp] = {"order_id": order_id, "end_ts": sim_now + timedelta(hours=dur_h)}
            points[cp]["status"] = "FAULTED"
            emit("ev.charger_status", cp, {
                "event_id": str(uuid.uuid4()), "event_type": "STATUS_CHANGED", "charge_point_id": cp,
                "status": "FAULTED", "power_kw": points[cp]["power_kw"], "connector": 1,
                "session_id": None, "ts": ts_now, "source": "simulator",
            })
            priority = random.choice(["LOW", "MEDIUM", "HIGH"])
            update_cp_db(cp, "FAULTED", sim_now)
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO maintenance_orders
                            (order_id, charge_point_id, created_at, closed_at, fault_type, priority, status, technician_code, updated_at)
                        VALUES (%s, %s, %s, NULL, %s, %s, 'OPEN', %s, %s)
                    """, (order_id, cp, ts_now, ft, priority, f"TECH-{random.randint(1, 12):02d}", ts_now))
            except Exception as exc:  # noqa: BLE001
                print(f"[simulator] warning insert order: {exc}", flush=True)
            n_faults += 1
            n_events += 1

        # ---- 5) heartbeats OCPP
        for cp in point_order:
            p = points[cp]
            if sim_now >= sim_now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(seconds=p["next_hb"]):
                # heartbeat du jour courant
                emit("ev.charger_status", cp, {
                    "event_id": str(uuid.uuid4()), "event_type": "STATUS_HEARTBEAT", "charge_point_id": cp,
                    "status": p["status"], "power_kw": p["power_kw"], "connector": 1,
                    "session_id": p["session_id"], "ts": ts_now, "source": "simulator",
                })
                p["next_hb"] += HEARTBEAT_MINUTES * 60
                if p["next_hb"] < (sim_now - sim_now.replace(hour=0, minute=0, second=0, microsecond=0)).total_seconds():
                    p["next_hb"] = (sim_now - sim_now.replace(hour=0, minute=0, second=0, microsecond=0)).total_seconds() + HEARTBEAT_MINUTES * 60
                n_events += 1

        producer.poll(0)
        if now_real - last_log >= 15:
            print(f"[simulator] sim_time={ts_now} actives={len(active)} pannes={len(faults)} "
                  f"sessions_live={n_live_sessions} pannes_live={n_faults} events={n_events}", flush=True)
            last_log = now_real
            tick = 0.25 if len(available) > 50 else min(tick * 1.2, 1.0)

    producer.flush(5)
    try:
        conn.close()
    except Exception:  # noqa: BLE001
        pass
    print("[simulator] arret propre", flush=True)


if __name__ == "__main__":
    main()
