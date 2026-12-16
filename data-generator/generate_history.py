#!/usr/bin/env python3
"""Generateur du jeu de donnees historique VoltPredict (batch + evenements de rejeu).

Produit dans data/batch/ :
  - stations.csv, charge_points.csv, tariffs.csv, holidays.csv
  - sessions_history.csv (~600k sessions sur 18 mois, avec ~0.3 % d'anomalies)
  - fault_intervals.csv
  - seed/subscribers.csv (identites fictives, uniquement pour la base ops)
  - replay_events.jsonl (evenements Kafka des dernieres heures, pour la reconciliation Lambda)
  - meta.json

Le script est deterministe (seed fixe) et vectorise (numpy/pandas) : ~10-20 s.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from datetime import datetime, timedelta, date

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Parametres
# ---------------------------------------------------------------------------
SEED = 42

CITIES = [
    ("Paris", 48.8566, 2.3522, 0.20),
    ("Lyon", 45.7640, 4.8357, 0.15),
    ("Marseille", 43.2965, 5.3698, 0.12),
    ("Toulouse", 43.6047, 1.4442, 0.11),
    ("Lille", 50.6292, 3.0573, 0.10),
    ("Bordeaux", 44.8378, -0.5792, 0.11),
    ("Nantes", 47.2184, -1.5536, 0.11),
    ("Nice", 43.7102, 7.2620, 0.10),
]
QUARTIERS = ["Centre", "Gare", "Universite", "Nord", "Sud", "Parc", "Marche", "Technopole", "Aeroport", "Plage"]

STATION_TYPES = ["urban", "retail", "parking", "highway", "workplace"]
STATION_TYPE_WEIGHTS = [0.40, 0.20, 0.15, 0.10, 0.15]
STATION_TYPE_LABEL = {
    "urban": "Urbain", "retail": "Centre commercial", "parking": "Parking",
    "highway": "Aire d'autoroute", "workplace": "Entreprise",
}

# Profils horaires (24 valeurs, normalises) par type de station
HOUR_PROFILES = {
    "urban":     np.array([2, 1, 1, 1, 1, 2, 4, 8, 11, 9, 8, 8, 9, 8, 8, 9, 10, 12, 13, 11, 8, 6, 5, 3], dtype=float),
    "retail":    np.array([0, 0, 0, 0, 0, 0, 1, 2, 3, 6, 9, 11, 12, 12, 12, 12, 11, 10, 8, 6, 4, 2, 1, 0], dtype=float),
    "parking":   np.array([3, 2, 2, 2, 2, 3, 5, 8, 11, 10, 9, 9, 9, 9, 9, 9, 9, 9, 8, 6, 5, 4, 4, 3], dtype=float),
    "highway":   np.array([3, 2, 2, 2, 3, 4, 6, 9, 11, 10, 9, 10, 11, 10, 9, 9, 10, 12, 11, 8, 6, 5, 4, 3], dtype=float),
    "workplace": np.array([1, 1, 1, 1, 1, 1, 2, 8, 15, 13, 10, 9, 9, 9, 9, 10, 11, 12, 8, 4, 2, 2, 1, 1], dtype=float),
}
for k in HOUR_PROFILES:
    HOUR_PROFILES[k] = HOUR_PROFILES[k] / HOUR_PROFILES[k].sum()

WEEKEND_FACTOR = {"urban": 1.10, "retail": 1.20, "parking": 1.05, "highway": 1.10, "workplace": 0.45}

# Classe de puissance / tarifs
POWER_CLASSES = [
    # power_kw, class, price_kwh, session_fee, base_charge_kw, load_factor, base_duration_min
    (7.4,  "SLOW", 0.29, 0.00, 7.4, 0.85, 85.0),
    (11.0, "SLOW", 0.29, 0.00, 11.0, 0.85, 70.0),
    (22.0, "SEMI", 0.39, 0.50, 22.0, 0.75, 55.0),
    (50.0, "FAST", 0.49, 1.00, 50.0, 0.55, 35.0),
    (150.0, "HPC", 0.59, 2.00, 150.0, 0.40, 25.0),
]
# Probabilite d'une puissance selon le type de station
POWER_PROBS = {
    "urban":     [0.20, 0.28, 0.30, 0.18, 0.04],
    "retail":    [0.05, 0.15, 0.35, 0.30, 0.15],
    "parking":   [0.25, 0.35, 0.28, 0.10, 0.02],
    "highway":   [0.00, 0.00, 0.10, 0.35, 0.55],
    "workplace": [0.30, 0.35, 0.28, 0.07, 0.00],
}
# Facteur de demande de base (sessions / point / jour) par type de station
BASE_DEMAND = {"urban": 2.7, "retail": 3.1, "parking": 1.9, "highway": 3.9, "workplace": 2.1}

FAULT_TYPES = ["HARDWARE", "CONNECTOR", "SOFTWARE", "PAYMENT", "MAINTENANCE"]

# Jours feries francais 2025-2026 (suffisant pour la fenetre de generation)
HOLIDAYS = [
    ("2025-01-01", "Jour de l'an"), ("2025-04-21", "Lundi de Paques"), ("2025-05-01", "Fete du Travail"),
    ("2025-05-08", "Victoire 1945"), ("2025-05-29", "Ascension"), ("2025-06-09", "Lundi de Pentecote"),
    ("2025-07-14", "Fete nationale"), ("2025-08-15", "Assomption"), ("2025-11-01", "Toussaint"),
    ("2025-11-11", "Armistice 1918"), ("2025-12-25", "Noel"),
    ("2026-01-01", "Jour de l'an"), ("2026-04-06", "Lundi de Paques"), ("2026-05-01", "Fete du Travail"),
    ("2026-05-08", "Victoire 1945"), ("2026-05-14", "Ascension"), ("2026-05-25", "Lundi de Pentecote"),
    ("2026-07-14", "Fete nationale"), ("2026-08-15", "Assomption"), ("2026-11-01", "Toussaint"),
    ("2026-11-11", "Armistice 1918"), ("2026-12-25", "Noel"),
    ("2027-01-01", "Jour de l'an"),
]


def floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def build_reference(rng: np.random.Generator, n_stations: int, n_charge_points: int):
    """Genere stations, charge_points, tariffs."""
    city_names = [c[0] for c in CITIES]
    city_weights = np.array([c[3] for c in CITIES])
    city_weights = city_weights / city_weights.sum()

    stations = []
    for i in range(n_stations):
        c_idx = int(rng.choice(len(CITIES), p=city_weights))
        city, lat0, lon0, _ = CITIES[c_idx]
        stype = str(rng.choice(STATION_TYPES, p=STATION_TYPE_WEIGHTS))
        quartier = str(rng.choice(QUARTIERS))
        stations.append({
            "station_id": f"ST-{i + 1:03d}",
            "name": f"{city} {quartier} {i + 1:03d}",
            "city": city,
            "address": f"{int(rng.integers(1, 250))} avenue {quartier}, {city}",
            "latitude": round(lat0 + float(rng.normal(0, 0.045)), 6),
            "longitude": round(lon0 + float(rng.normal(0, 0.055)), 6),
            "station_type": stype,
            "opening_year": int(rng.integers(2016, 2026)),
        })
    stations_df = pd.DataFrame(stations)

    # Repartition des bornes : minimum 2 par station, le reste selon le type
    type_weight = {"urban": 1.0, "retail": 1.8, "parking": 1.2, "highway": 2.0, "workplace": 0.9}
    weights = np.array([type_weight[t] for t in stations_df["station_type"]])
    counts = np.full(n_stations, 2, dtype=int)
    remaining = n_charge_points - 2 * n_stations
    probs = weights / weights.sum()
    extra = rng.multinomial(remaining, probs)
    counts += extra

    cp_rows = []
    cp_counter = 0
    for s_idx, st in stations_df.iterrows():
        for _ in range(int(counts[s_idx])):
            cp_counter += 1
            stype = st["station_type"]
            p = np.array(POWER_PROBS[stype], dtype=float)
            p = p / p.sum()
            p_idx = int(rng.choice(len(POWER_CLASSES), p=p))
            power_kw, pclass, *_ = POWER_CLASSES[p_idx]
            if power_kw <= 22.0:
                connector = "Type2"
            elif power_kw == 50.0:
                connector = "CHAdeMO" if rng.random() < 0.12 else "CCS"
            else:
                connector = "CCS"
            cp_rows.append({
                "charge_point_id": f"CP-{cp_counter:04d}",
                "station_id": st["station_id"],
                "power_kw": power_kw,
                "power_class": pclass,
                "connector_type": connector,
                "firmware_version": str(rng.choice(["v2.1.0", "v2.2.3", "v2.3.1", "v3.0.0"], p=[0.3, 0.3, 0.25, 0.15])),
                "status": "AVAILABLE",
                "is_active": bool(rng.random() > 0.01),
            })
    cp_df = pd.DataFrame(cp_rows)
    assert len(cp_df) == n_charge_points, len(cp_df)

    tariffs = []
    seen = set()
    for power_kw, pclass, price, fee, *_ in POWER_CLASSES:
        if pclass in seen:
            continue
        seen.add(pclass)
        tariffs.append({
            "tariff_id": f"T-{pclass}",
            "power_class": pclass,
            "price_per_kwh": price,
            "session_fee_eur": fee,
            "valid_from": "2024-01-01",
            "valid_to": "2099-12-31",
        })
    tariffs_df = pd.DataFrame(tariffs)
    return stations_df, cp_df, tariffs_df, seen


def generate_sessions(rng, stations_df, cp_df, now: datetime, history_days: int,
                      n_subscribers: int):
    """Genere l'historique des sessions terminees avant `now` (vectorise par borne)."""
    start_dt = (now - timedelta(days=history_days)).replace(minute=0, second=0, microsecond=0)
    # Fenetre de jours complets pour simplifier
    start_date = start_dt.date()
    end_date = now.date()
    n_days = (end_date - start_date).days + 1
    day_dates = [start_date + timedelta(days=i) for i in range(n_days)]
    dow = np.array([d.weekday() for d in day_dates])  # 0=lundi
    is_weekend = dow >= 5
    # Saisonnalite douce (vacances d'ete + fetes)
    day_of_year = np.array([d.timetuple().tm_yday for d in day_dates])
    season = 1.0 + 0.10 * np.sin(2 * math.pi * (day_of_year - 100) / 365.0)

    stype_by_station = stations_df.set_index("station_id")["station_type"].to_dict()
    hour_profiles = {k: v.copy() for k, v in HOUR_PROFILES.items()}

    # Correspondance puissance -> parametres
    pc_map = {row[0]: row for row in POWER_CLASSES}
    base_seconds = np.array([datetime.combine(d, datetime.min.time()).timestamp() for d in day_dates])

    all_frames = []
    seq = 0
    for idx, cp in cp_df.iterrows():
        if not cp["is_active"]:
            continue
        stype = stype_by_station[cp["station_id"]]
        power_kw, pclass, price, fee, _, load_factor, base_dur = pc_map[float(cp["power_kw"])]
        pop = float(rng.uniform(0.55, 1.65))
        lam = BASE_DEMAND[stype] * pop * season.copy()
        lam = np.where(is_weekend, lam * WEEKEND_FACTOR[stype], lam)
        counts = rng.poisson(np.clip(lam, 0, None))
        total = int(counts.sum())
        if total == 0:
            continue
        day_idx = np.repeat(np.arange(n_days), counts)
        hours = rng.choice(24, size=total, p=hour_profiles[stype])
        minutes = rng.integers(0, 60, size=total)
        seconds = rng.integers(0, 60, size=total)
        start_epoch = base_seconds[day_idx] + hours * 3600 + minutes * 60 + seconds

        # Duree : lognormale autour de la duree moyenne de la classe de puissance
        sigma = 0.55
        mu = math.log(base_dur) - 0.5 * sigma * sigma
        dur = np.clip(rng.lognormal(mu, sigma, size=total), 5.0, 300.0)
        # Le week-end / nuit : un peu plus long
        dur = dur * np.where((hours >= 22) | (hours < 6), 0.8, 1.0)
        dur = np.round(dur, 1)

        load = load_factor * rng.lognormal(0.0, 0.12, size=total)
        energy = np.minimum(power_kw * load * dur / 60.0, power_kw * dur / 60.0)
        energy = np.round(np.clip(energy, 0.5, None), 2)
        interrupted = rng.random(total) < 0.06
        dur = np.where(interrupted, np.maximum(5.0, np.round(dur * 0.6, 1)), dur)
        energy = np.where(interrupted, np.round(energy * 0.6, 2), energy)

        cost = np.round(energy * price + fee, 2)
        status = np.where(interrupted, "INTERRUPTED", "COMPLETED")
        start_soc = rng.integers(10, 46, size=total)
        end_soc = np.clip(start_soc + energy / 60.0 * 100.0, 20, 98).astype(int)
        sub_idx = rng.integers(0, n_subscribers, size=total)

        end_epoch = start_epoch + dur * 60.0
        # On ne garde que les sessions terminees avant `now`
        mask = end_epoch <= now.timestamp()
        if not mask.any():
            continue
        start_epoch, end_epoch, dur, energy, cost, status, start_soc, end_soc = (
            start_epoch[mask], end_epoch[mask], dur[mask], energy[mask], cost[mask],
            status[mask], start_soc[mask], end_soc[mask],
        )
        sub_idx = sub_idx[mask]
        n = len(start_epoch)
        seq_start = seq + 1
        seq += n
        session_ids = [f"S-{s:08d}" for s in range(seq_start, seq_start + n)]
        meter_start = np.round(rng.uniform(1000, 50000, size=n), 2)
        df = pd.DataFrame({
            "session_id": session_ids,
            "charge_point_id": cp["charge_point_id"],
            "subscriber_key": [f"sub_{s:012x}" for s in sub_idx],
            "start_ts": pd.to_datetime(start_epoch, unit="s").strftime("%Y-%m-%dT%H:%M:%S"),
            "end_ts": pd.to_datetime(end_epoch, unit="s").strftime("%Y-%m-%dT%H:%M:%S"),
            "duration_min": dur,
            "energy_kwh": energy,
            "start_soc_pct": start_soc,
            "end_soc_pct": end_soc,
            "tariff_id": f"T-{pclass}",
            "cost_eur": cost,
            "status": status,
            "meter_start_kwh": meter_start,
            "meter_end_kwh": np.round(meter_start + energy, 2),
        })
        all_frames.append(df)

    sessions = pd.concat(all_frames, ignore_index=True)
    sessions = sessions.sort_values("start_ts").reset_index(drop=True)
    return sessions


def inject_anomalies(rng, sessions: pd.DataFrame) -> pd.DataFrame:
    """Injecte ~0.3 % d'anomalies dans l'export brut (peloton de qualite)."""
    df = sessions.copy()
    n = len(df)
    idx = rng.choice(n, size=max(10, int(n * 0.003)), replace=False)
    anomalies = []
    k = len(idx)
    # doublons exacts
    dup_idx = idx[: max(1, k // 6)]
    anomalies.append(df.iloc[dup_idx])
    # date de fin manquante
    m_null_end = idx[k // 6: 2 * k // 6]
    t = df.iloc[m_null_end].copy()
    t["end_ts"] = None
    anomalies.append(t)
    # energie negative
    m_neg = idx[2 * k // 6: 3 * k // 6]
    t = df.iloc[m_neg].copy()
    t["energy_kwh"] = -t["energy_kwh"].abs()
    anomalies.append(t)
    # fin avant debut
    m_dates = idx[3 * k // 6: 4 * k // 6]
    t = df.iloc[m_dates].copy()
    t["start_ts"], t["end_ts"] = t["end_ts"].values, t["start_ts"].values
    anomalies.append(t)
    # statut inconnu
    m_status = idx[4 * k // 6: 5 * k // 6]
    t = df.iloc[m_status].copy()
    t["status"] = "UNKNOWN"
    anomalies.append(t)
    # cout negatif
    m_cost = idx[5 * k // 6:]
    t = df.iloc[m_cost].copy()
    t["cost_eur"] = -t["cost_eur"].abs()
    anomalies.append(t)
    out = pd.concat([df] + anomalies, ignore_index=True)
    return out.sample(frac=1.0, random_state=7).reset_index(drop=True)


def generate_faults(rng, cp_df, now: datetime, history_days: int):
    start_dt = now - timedelta(days=history_days)
    rows = []
    fid = 0
    active_cps = cp_df[cp_df["is_active"]]["charge_point_id"].tolist()
    for cp in active_cps:
        # ~1 panne tous les 2,5 ans par borne
        n_faults = rng.poisson(history_days / 900.0)
        for _ in range(n_faults):
            fid += 1
            f_start = start_dt + timedelta(seconds=float(rng.uniform(0, history_days * 86400)))
            duration_h = float(np.clip(rng.exponential(2.5), 0.5, 18.0))
            f_end = f_start + timedelta(hours=duration_h)
            if f_end > now:
                f_end = now
            rows.append({
                "fault_id": f"F-{fid:06d}",
                "charge_point_id": cp,
                "fault_start_ts": f_start.replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%S"),
                "fault_end_ts": f_end.replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%S"),
                "fault_type": str(rng.choice(FAULT_TYPES, p=[0.35, 0.25, 0.15, 0.10, 0.15])),
                "severity": str(rng.choice(["LOW", "MEDIUM", "HIGH"], p=[0.35, 0.45, 0.20])),
            })
    return pd.DataFrame(rows)


def generate_subscribers(rng, n_subscribers: int):
    """Identites fictives : restent dans ops.subscribers (jamais dans le lakehouse)."""
    first = ["Camille", "Alex", "Jordan", "Sacha", "Charlie", "Morgan", "Lou", "Robin", "Noa", "Eden",
             "Marie", "Paul", "Julie", "Hugo", "Lea", "Nathan", "Chloe", "Lucas", "Manon", "Theo",
             "Emma", "Louis", "Ines", "Gabriel", "Jade", "Raphael", "Louise", "Arthur", "Alice", "Jules"]
    last = ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand", "Leroy",
            "Moreau", "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "David", "Bertrand", "Roux",
            "Vincent", "Fournier", "Morel", "Girard", "Andre", "Mercier", "Dupont", "Blanc"]
    rows = []
    for s in range(n_subscribers):
        fn = first[int(rng.integers(0, len(first)))]
        ln = last[int(rng.integers(0, len(last)))]
        rows.append({
            "subscriber_key": f"sub_{s:012x}",
            "full_name": f"{fn} {ln}",
            "email": f"{fn.lower()}.{ln.lower()}{s}@example.invalid",
            "plate_number": f"{rng.choice(list('ABCDEFGHJKLMNPQRSTUVWXYZ'))}{rng.choice(list('ABCDEFGHJKLMNPQRSTUVWXYZ'))}-{int(rng.integers(100, 999))}-{rng.choice(list('ABCDEFGHJKLMNPQRSTUVWXYZ'))}{rng.choice(list('ABCDEFGHJKLMNPQRSTUVWXYZ'))}",
        })
    return pd.DataFrame(rows)


def build_replay_events(sessions_clean: pd.DataFrame, faults_df: pd.DataFrame,
                        replay_start: datetime, replay_end: datetime):
    """Construit les evenements Kafka (start/end + statuts) des sessions terminees
    dans [replay_start, replay_end) pour la reconciliation Lambda batch/speed."""
    rs = replay_start.strftime("%Y-%m-%dT%H:%M:%S")
    re_ = replay_end.strftime("%Y-%m-%dT%H:%M:%S")
    sel = sessions_clean[(sessions_clean["end_ts"] >= rs) & (sessions_clean["end_ts"] < re_)].copy()
    events = []
    for _, s in sel.iterrows():
        cp = s["charge_point_id"]
        events.append((s["start_ts"], "ev.session_events", cp, {
            "event_id": f"replay-{s['session_id']}-start", "event_type": "SESSION_STARTED",
            "session_id": s["session_id"], "charge_point_id": cp, "subscriber_key": s["subscriber_key"],
            "ts": s["start_ts"], "energy_kwh": 0.0, "duration_min": 0.0, "tariff_id": s["tariff_id"],
            "cost_eur": 0.0, "status": "CHARGING",
        }))
        events.append((s["start_ts"], "ev.charger_status", cp, {
            "event_id": f"replay-{s['session_id']}-st-start", "event_type": "STATUS_CHANGED",
            "charge_point_id": cp, "status": "CHARGING", "power_kw": None, "connector": 1,
            "session_id": s["session_id"], "ts": s["start_ts"], "source": "replay",
        }))
        events.append((s["end_ts"], "ev.session_events", cp, {
            "event_id": f"replay-{s['session_id']}-end", "event_type": "SESSION_ENDED",
            "session_id": s["session_id"], "charge_point_id": cp, "subscriber_key": s["subscriber_key"],
            "ts": s["end_ts"], "energy_kwh": float(s["energy_kwh"]), "duration_min": float(s["duration_min"]),
            "tariff_id": s["tariff_id"], "cost_eur": float(s["cost_eur"]), "status": s["status"],
        }))
        events.append((s["end_ts"], "ev.charger_status", cp, {
            "event_id": f"replay-{s['session_id']}-st-end", "event_type": "STATUS_CHANGED",
            "charge_point_id": cp, "status": "AVAILABLE", "power_kw": None, "connector": 1,
            "session_id": s["session_id"], "ts": s["end_ts"], "source": "replay",
        }))
    events.sort(key=lambda x: (x[0], x[1]))
    return [{"topic": t, "key": k, "event": e} for _, t, k, e in events]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out-dir", default=os.path.join(os.path.dirname(__file__), "..", "data", "batch"))
    parser.add_argument("--history-days", type=int, default=int(os.getenv("HISTORY_DAYS", "540")))
    parser.add_argument("--n-stations", type=int, default=int(os.getenv("N_STATIONS", "100")))
    parser.add_argument("--n-charge-points", type=int, default=int(os.getenv("N_CHARGE_POINTS", "400")))
    parser.add_argument("--n-subscribers", type=int, default=int(os.getenv("N_SUBSCRIBERS", "25000")))
    parser.add_argument("--overlap-hours", type=int, default=int(os.getenv("RECON_OVERLAP_HOURS", "3")))
    parser.add_argument("--now", default=None, help="Timestamp ISO de reference (defaut: maintenant)")
    args = parser.parse_args()

    out_dir = os.path.abspath(args.out_dir)
    seed_dir = os.path.join(out_dir, "seed")
    os.makedirs(seed_dir, exist_ok=True)

    if args.now:
        now = datetime.fromisoformat(args.now).replace(microsecond=0)
    else:
        now = datetime.now().replace(microsecond=0)

    rng = np.random.default_rng(SEED)
    stations_df, cp_df, tariffs_df, _ = build_reference(rng, args.n_stations, args.n_charge_points)
    sessions_clean = generate_sessions(rng, stations_df, cp_df, now, args.history_days, args.n_subscribers)
    faults_df = generate_faults(rng, cp_df, now, args.history_days)
    subscribers_df = generate_subscribers(rng, args.n_subscribers)
    holidays_df = pd.DataFrame(HOLIDAYS, columns=["date", "holiday_name"])

    # Fenetre de reconciliation : heures completes avant `now`
    recon_end = floor_hour(now)
    recon_start = recon_end - timedelta(hours=args.overlap_hours)
    replay = build_replay_events(sessions_clean, faults_df, recon_start, recon_end)

    # Export des fichiers
    stations_df.to_csv(os.path.join(out_dir, "stations.csv"), index=False)
    cp_df.drop(columns=["power_class"]).to_csv(os.path.join(out_dir, "charge_points.csv"), index=False)
    tariffs_df.to_csv(os.path.join(out_dir, "tariffs.csv"), index=False)
    holidays_df.to_csv(os.path.join(out_dir, "holidays.csv"), index=False)
    faults_df.to_csv(os.path.join(out_dir, "fault_intervals.csv"), index=False)
    subscribers_df.to_csv(os.path.join(seed_dir, "subscribers.csv"), index=False)

    sessions_raw = inject_anomalies(rng, sessions_clean)
    sessions_raw.to_csv(os.path.join(out_dir, "sessions_history.csv"), index=False)

    with open(os.path.join(out_dir, "replay_events.jsonl"), "w", encoding="utf-8") as f:
        for ev in replay:
            f.write(json.dumps(ev) + "\n")

    meta = {
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%S"),
        "now": now.strftime("%Y-%m-%dT%H:%M:%S"),
        "history_start": (now - timedelta(days=args.history_days)).strftime("%Y-%m-%dT%H:%M:%S"),
        "recon_window_start": recon_start.strftime("%Y-%m-%dT%H:%M:%S"),
        "recon_window_end": recon_end.strftime("%Y-%m-%dT%H:%M:%S"),
        "counts": {
            "sessions_clean": int(len(sessions_clean)),
            "sessions_raw": int(len(sessions_raw)),
            "faults": int(len(faults_df)),
            "replay_events": int(len(replay)),
            "stations": int(len(stations_df)),
            "charge_points": int(len(cp_df)),
        },
    }
    with open(os.path.join(out_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)

    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
