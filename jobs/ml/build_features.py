#!/usr/bin/env python3
"""Construit le dataset d'entrainement ML dans gold/ml_availability_dataset.

Fenetre : ML_TRAIN_DAYS derniers jours (defaut 150), creneaux de 30 min en
heures d'ouverture, echantillon deterministe ML_SAMPLE_PCT %.
L'echantillon reste volontairement modeste (~250-300k lignes) pour un
entrainement MLlib rapide (quelques dizaines de secondes sur Docker local).
"""
from __future__ import annotations

import os
import sys
import time

from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402
from jobs.ml import features  # noqa: E402


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-ml-features")
    conn = db.get_conn()

    now_idx = features.current_slot_idx()
    train_end_idx = now_idx - 1                    # dernier creneau complet
    train_start_idx = train_end_idx - S.ML_TRAIN_DAYS * 48
    grid_start_idx = train_start_idx - 336         # lookback 7 jours pour les fenetres glissantes

    df = features.compute_features(spark, grid_start_idx, train_end_idx,
                                   output_slot_idx=None, sample_pct=S.ML_SAMPLE_PCT)
    out_path = S.gold("ml_availability_dataset")
    SP.write_delta(df, out_path, mode="overwrite")

    stats = df.agg(
        F.count("*").alias("rows"),
        F.round(F.avg("label_available"), 4).alias("positive_rate"),
        F.countDistinct("charge_point_id").alias("charge_points"),
        F.min("slot_ts").alias("min_slot_ts"),
        F.max("slot_ts").alias("max_slot_ts"),
    ).first()
    rows = int(stats["rows"])
    positive_rate = float(stats["positive_rate"] or 0.0)
    db.log_health(conn, "build_ml_features", "gold", "ml_availability_dataset", rows_in=rows, rows_out=rows,
                  latency_ms=int((time.time() - t0) * 1000), status="OK",
                  details={"train_days": S.ML_TRAIN_DAYS, "sample_pct": S.ML_SAMPLE_PCT,
                           "positive_rate": positive_rate})
    print(f"[ml-features] {rows} lignes, taux de disponibilite={positive_rate:.3f}, "
          f"bornes={stats['charge_points']}, slots=[{stats['min_slot_ts']} -> {stats['max_slot_ts']}]")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
