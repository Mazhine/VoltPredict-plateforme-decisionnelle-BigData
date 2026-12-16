#!/usr/bin/env python3
"""Scoring batch "temps quasi reel" : charge le modele champion depuis le registre
MLflow et predit la probabilite de disponibilite de chaque borne a t + 30 min.

Sorties :
  - gold/predictions_latest (Delta)
  - serving.predictions_latest (PostgreSQL, consomme par Superset / Grafana)
"""
from __future__ import annotations

import os
import sys
import time

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402
from jobs.ml import features  # noqa: E402


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-ml-score")
    conn = db.get_conn()

    mlflow.set_tracking_uri(S.MLFLOW_TRACKING_URI)
    client = MlflowClient(tracking_uri=S.MLFLOW_TRACKING_URI)
    mv = client.get_model_version_by_alias(S.MLFLOW_MODEL_NAME, S.MLFLOW_MODEL_ALIAS)
    model_uri = f"models:/{S.MLFLOW_MODEL_NAME}@{S.MLFLOW_MODEL_ALIAS}"
    threshold = 0.5
    print(f"[ml-score] chargement du modele champion {S.MLFLOW_MODEL_NAME} v{mv.version}...")
    model = mlflow.spark.load_model(model_uri)

    target_idx = features.current_slot_idx()
    target_ts = features.slot_idx_to_datetime(target_idx) + __import__("datetime").timedelta(minutes=30)
    grid_start_idx = target_idx - 336

    df = features.compute_features(spark, grid_start_idx, target_idx,
                                   output_slot_idx=target_idx, sample_pct=0)
    df = df.select(
        *[F.col(c).cast("double") for c in S.NUMERIC_FEATURES],
        *[F.col(c).cast("string") for c in S.CATEGORICAL_FEATURES],
        F.col("label_available"), F.col("charge_point_id"), F.col("station_id"),
        F.col("station_name"), F.col("slot_ts"),
    ).dropna(subset=S.FEATURE_COLS)

    # Le plan de `compute_features` est profond (~20 jointures + fenetres) : on le
    # materialise avant d'appliquer le pipeline ML, sinon l'analyse du plan complet
    # (features + StringIndexer + OneHotEncoder + VectorAssembler) sature le heap.
    SP.write_delta(df, S.gold("ml_scoring_features"), mode="overwrite")
    df = SP.read_delta(spark, S.gold("ml_scoring_features"))

    preds = model.transform(df)
    proba = vector_to_array(F.col("probability"))[1]
    out = preds.select(
        "charge_point_id", "station_id", "station_name", "city",
        F.col("power_kw").cast("double").alias("power_kw"),
        F.current_timestamp().alias("scored_at"),
        F.lit(target_ts).cast("timestamp").alias("target_ts"),
        F.round(proba.cast("double"), 4).alias("prob_available"),
        F.round(F.lit(1.0) - proba.cast("double"), 4).alias("prob_unavailable"),
        (proba >= F.lit(threshold)).alias("predicted_available"),
        F.lit(S.MLFLOW_MODEL_NAME).alias("model_name"),
        F.lit(str(mv.version)).alias("model_version"),
        F.lit(threshold).alias("threshold"),
        F.when(proba < F.lit(0.50), F.lit("HIGH"))
         .when(proba < F.lit(0.75), F.lit("MEDIUM"))
         .otherwise(F.lit("LOW")).alias("risk_level"),
    )

    SP.write_delta(out, S.gold("predictions_latest"), mode="overwrite")
    out = SP.read_delta(spark, S.gold("predictions_latest"))

    cols = ["charge_point_id", "station_id", "station_name", "city", "power_kw", "scored_at",
            "target_ts", "prob_available", "prob_unavailable", "predicted_available",
            "model_name", "model_version", "threshold", "risk_level"]
    n = db.export_df_to_pg(conn, out, "serving", "predictions_latest", columns=cols, mode="replace")
    db.log_health(conn, "ml_score", "gold", "predictions_latest", rows_in=n, rows_out=n,
                  latency_ms=int((time.time() - t0) * 1000), status="OK",
                  details={"model_version": str(mv.version), "target_ts": str(target_ts),
                           "high_risk": out.filter(F.col("risk_level") == "HIGH").count()})
    print(f"[ml-score] {n} predictions ecrites (cible {target_ts}, modele v{mv.version})")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
