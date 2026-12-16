#!/usr/bin/env python3
"""Watchdog de fraicheur du volet temps reel (appele par le DAG toutes les 5 min).

Controles :
  - ecart entre l'heure courante et le dernier evenement recu (serving.realtime_charger_status)
  - ecart entre l'heure courante et le dernier micro-lot streaming (pipeline_health)
  - volume de bornes suivies et de minutes agregees sur les 15 dernieres minutes
Ecrit un enregistrement `freshness_check` dans serving.pipeline_health (statut OK / WARN).
"""
from __future__ import annotations

import os
import sys
from datetime import datetime

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db  # noqa: E402

WARN_STALE_SECONDS = int(os.getenv("WATCHDOG_WARN_STALE_SECONDS", "600"))
ERROR_STALE_SECONDS = int(os.getenv("WATCHDOG_ERROR_STALE_SECONDS", "1800"))


def main():
    conn = db.get_conn()
    with conn.cursor() as cur:
        cur.execute("""SELECT COUNT(*), COUNT(*) FILTER (WHERE status='AVAILABLE'), MAX(updated_at),
                              MAX(last_event_ts)
                       FROM serving.realtime_charger_status""")
        n_points, n_available, last_updated, last_event = cur.fetchone()
        cur.execute("""SELECT MAX(recorded_at) FROM serving.pipeline_health
                       WHERE component IN ('streaming_events','streaming_cdc') AND status='OK'""")
        last_stream = cur.fetchone()[0]
        cur.execute("""SELECT COUNT(*), COALESCE(SUM(events_total),0), COALESCE(SUM(energy_kwh),0)
                       FROM serving.realtime_kpi_minute WHERE minute_ts >= NOW() - INTERVAL '15 minutes'""")
        minutes_15, events_15, energy_15 = cur.fetchone()

    # Les colonnes serving.* sont timestamptz : PostgreSQL renvoie des datetimes
    # conscients du fuseau, il faut donc un "now" lui aussi aware.
    now = datetime.now(last_updated.tzinfo) if last_updated else datetime.now()
    stale = int((now - last_updated).total_seconds()) if last_updated else None
    stream_stale = int((now - last_stream).total_seconds()) if last_stream else None
    if stale is None or stale > ERROR_STALE_SECONDS:
        status = "ERROR"
    elif stale > WARN_STALE_SECONDS or n_points == 0:
        status = "WARN"
    else:
        status = "OK"

    details = {
        "charge_points_suivies": int(n_points or 0),
        "charge_points_disponibles": int(n_available or 0),
        "dernier_evenement": last_event.isoformat() if last_event else None,
        "fraicheur_evenements_s": stale,
        "fraicheur_streaming_s": stream_stale,
        "minutes_agregees_15min": int(minutes_15 or 0),
        "evenements_15min": int(events_15 or 0),
        "energie_15min_kwh": round(float(energy_15 or 0), 2),
    }
    db.log_health(conn, "freshness_check", "serving", "realtime_charger_status", rows_in=int(n_points or 0),
                  rows_out=int(n_points or 0), status=status,
                  details=details)
    print(f"[watchdog] statut={status} bornes={n_points} dispo={n_available} fraicheur={stale}s "
          f"stream={stream_stale}s events_15min={events_15}")
    conn.close()


if __name__ == "__main__":
    main()
