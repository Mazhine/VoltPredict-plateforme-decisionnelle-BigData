#!/usr/bin/env python3
"""Entrainement / evaluation legers Spark MLlib + suivi MLflow.

Deux modeles candidats (volontairement simples et rapides) :
  1. Regression logistique regularisee (baseline lineaire)
  2. GBTClassifier (30 iterations, profondeur 5)
Selection sur validation temporelle (AUC ROC), rapport sur le test (15% final).
Le meilleur modele est enregistre dans le registre MLflow et promu alias "champion".
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone

import mlflow
import mlflow.spark
import numpy as np
import pandas as pd
import psycopg2
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from sklearn.metrics import confusion_matrix, roc_curve

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

FIG_DIR = os.path.join(S.PROJECT_ROOT, "docs", "figures")


def _save_png(fig, name: str):
    os.makedirs(FIG_DIR, exist_ok=True)
    path = os.path.join(FIG_DIR, name)
    fig.tight_layout()
    fig.savefig(path, dpi=130, bbox_inches="tight")
    return path


def build_preprocessing():
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
                for c in S.CATEGORICAL_FEATURES]
    encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in S.CATEGORICAL_FEATURES],
                            outputCols=[f"{c}_ohe" for c in S.CATEGORICAL_FEATURES],
                            dropLast=False, handleInvalid="keep")
    assembler_inputs = [f"{c}_ohe" for c in S.CATEGORICAL_FEATURES] + S.NUMERIC_FEATURES
    assembler = VectorAssembler(inputCols=assembler_inputs, outputCol="features", handleInvalid="skip")
    return indexers + [encoder, assembler]


def evaluate(preds, label_col: str = "label") -> dict:
    """Calcule les metriques binaire (classe positive = disponible)."""
    total = preds.count()
    metrics = {}
    ev_roc = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol="probability",
                                           metricName="areaUnderROC")
    ev_pr = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol="probability",
                                          metricName="areaUnderPR")
    metrics["auc_roc"] = float(ev_roc.evaluate(preds))
    metrics["auc_pr"] = float(ev_pr.evaluate(preds))
    counts = preds.agg(
        F.sum(F.when((F.col(label_col) == 1) & (F.col("prediction") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col(label_col) == 0) & (F.col("prediction") == 0), 1).otherwise(0)).alias("tn"),
        F.sum(F.when((F.col(label_col) == 0) & (F.col("prediction") == 1), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col(label_col) == 1) & (F.col("prediction") == 0), 1).otherwise(0)).alias("fn"),
    ).first()
    tp, tn, fp, fn = int(counts["tp"] or 0), int(counts["tn"] or 0), int(counts["fp"] or 0), int(counts["fn"] or 0)
    prec_1 = tp / (tp + fp) if (tp + fp) else 0.0
    rec_1 = tp / (tp + fn) if (tp + fn) else 0.0
    f1_1 = 2 * prec_1 * rec_1 / (prec_1 + rec_1) if (prec_1 + rec_1) else 0.0
    prec_0 = tn / (tn + fn) if (tn + fn) else 0.0
    rec_0 = tn / (tn + fp) if (tn + fp) else 0.0
    f1_0 = 2 * prec_0 * rec_0 / (prec_0 + rec_0) if (prec_0 + rec_0) else 0.0
    metrics.update({
        "accuracy": (tp + tn) / total if total else 0.0,
        "precision_available": prec_1, "recall_available": rec_1, "f1_available": f1_1,
        "unavailable_precision": prec_0, "unavailable_recall": rec_0, "unavailable_f1": f1_0,
        "test_rows": total, "tp": tp, "tn": tn, "fp": fp, "fn": fn,
    })
    return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in metrics.items()}


def candidate_models():
    return {
        "logistic_regression": LogisticRegression(
            labelCol="label", featuresCol="features", maxIter=60, regParam=0.05, elasticNetParam=0.0),
        "gbt_classifier": GBTClassifier(
            labelCol="label", featuresCol="features", maxIter=30, maxDepth=5, stepSize=0.1, seed=S.ML_RANDOM_SEED),
    }, {
        "logistic_regression": {"maxIter": 60, "regParam": 0.05, "elasticNetParam": 0.0},
        "gbt_classifier": {"maxIter": 30, "maxDepth": 5, "stepSize": 0.1, "seed": S.ML_RANDOM_SEED},
    }


def feature_names(model) -> list[str]:
    names: list[str] = []
    for c, idx_model in zip(S.CATEGORICAL_FEATURES, [st for st in model.stages if st.__class__.__name__ == "StringIndexerModel"]):
        labels = list(idx_model.labels)
        names.extend([f"{c}={lab}" for lab in labels])
    names.extend(S.NUMERIC_FEATURES)
    return names


def plot_roc(roc_data: dict, best_family: str):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(6.4, 5.2))
    for fam, (fpr, tpr, auc) in roc_data.items():
        lw = 2.6 if fam == best_family else 1.4
        ls = "-" if fam == best_family else "--"
        ax.plot(fpr, tpr, lw=lw, ls=ls, label=f"{fam} (AUC={auc:.3f})")
    ax.plot([0, 1], [0, 1], color="#999999", lw=1, ls=":")
    ax.set_xlabel("Taux de faux positifs")
    ax.set_ylabel("Taux de vrais positifs")
    ax.set_title("Courbes ROC - jeu de test (classe positive = disponible)")
    ax.legend(loc="lower right", fontsize=9)
    ax.grid(alpha=0.25)
    return _save_png(fig, "ml_roc_curve.png")


def plot_confusion(metrics: dict):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    cm = np.array([[metrics["tn"], metrics["fp"]], [metrics["fn"], metrics["tp"]]])
    fig, ax = plt.subplots(figsize=(5.4, 4.6))
    im = ax.imshow(cm, cmap="Blues")
    labels = [["Vrai negatif", "Faux positif"], ["Faux negatif", "Vrai positif"]]
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{labels[i][j]}\n{cm[i, j]:,}".replace(",", " "), ha="center", va="center",
                    color="white" if cm[i, j] > cm.max() / 2 else "#111111", fontsize=10)
    ax.set_xticks([0, 1], ["Predit disponible", "Predit indisponible"])
    ax.set_yticks([0, 1], ["Reel disponible", "Reel indisponible"])
    ax.set_title("Matrice de confusion - modele champion (test)")
    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    return _save_png(fig, "ml_confusion_matrix.png")


def plot_importance(model, family: str, names: list[str]):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    final = model.stages[-1]
    if family == "gbt_classifier":
        vals = final.featureImportances.toArray()
    else:
        vals = np.abs(final.coefficients.toArray())
    n = min(len(vals), len(names))
    vals, names = vals[:n], names[:n]
    s = pd.Series(vals, index=names).sort_values(ascending=False).head(15)[::-1]
    fig, ax = plt.subplots(figsize=(7.6, 5.6))
    ax.barh(s.index, s.values, color="#1f77b4")
    ax.set_title(f"Top 15 des features - {family}")
    ax.set_xlabel("Importance" if family == "gbt_classifier" else "|coefficient|")
    ax.grid(axis="x", alpha=0.25)
    return _save_png(fig, "ml_feature_importance.png")


def log_run_to_pg(conn, rows: list[dict]):
    with conn.cursor() as cur:
        cur.execute("UPDATE serving.model_metrics SET is_champion = FALSE")
        for r in rows:
            cur.execute("""
                INSERT INTO serving.model_metrics
                    (run_id, model_name, model_family, auc_roc, auc_pr, accuracy,
                     precision_available, recall_available, f1_available,
                     unavailable_precision, unavailable_recall, unavailable_f1,
                     test_rows, is_champion, trained_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (run_id, model_name) DO UPDATE SET
                    auc_roc=EXCLUDED.auc_roc, auc_pr=EXCLUDED.auc_pr, accuracy=EXCLUDED.accuracy,
                    precision_available=EXCLUDED.precision_available, recall_available=EXCLUDED.recall_available,
                    f1_available=EXCLUDED.f1_available, unavailable_precision=EXCLUDED.unavailable_precision,
                    unavailable_recall=EXCLUDED.unavailable_recall, unavailable_f1=EXCLUDED.unavailable_f1,
                    test_rows=EXCLUDED.test_rows, is_champion=EXCLUDED.is_champion, trained_at=EXCLUDED.trained_at
            """, (r["run_id"], r["model_name"], r["model_family"], r["auc_roc"], r["auc_pr"], r["accuracy"],
                  r["precision_available"], r["recall_available"], r["f1_available"],
                  r["unavailable_precision"], r["unavailable_recall"], r["unavailable_f1"],
                  r["test_rows"], r["is_champion"], r["trained_at"]))


def main():
    t0 = time.time()
    spark = SP.get_spark("voltpredict-ml-train")
    conn = db.get_conn()
    os.makedirs(FIG_DIR, exist_ok=True)

    raw = SP.read_delta(spark, S.gold("ml_availability_dataset"))
    raw = raw.select(
        *[F.col(c).cast("double") for c in [S.LABEL_COL] + S.NUMERIC_FEATURES],
        *[F.col(c).cast("string") for c in S.CATEGORICAL_FEATURES],
        F.col("slot_idx"), F.col("slot_ts"), F.col("charge_point_id"), F.col("station_id"),
    ).withColumnRenamed(S.LABEL_COL, "label")
    # Nettoyage minimal : pas de features nulles
    raw = raw.dropna(subset=S.FEATURE_COLS + ["label"]).cache()
    total_rows = raw.count()

    # Decoupage temporel : train 70% / validation 15% / test 15%
    q = raw.approxQuantile("slot_idx", [0.70, 0.85], 0.001)
    t_val, t_test = int(q[0]), int(q[1])
    train = raw.filter(F.col("slot_idx") <= t_val).cache()
    valid = raw.filter((F.col("slot_idx") > t_val) & (F.col("slot_idx") <= t_test)).cache()
    test = raw.filter(F.col("slot_idx") > t_test).cache()
    print(f"[ml-train] dataset={total_rows} lignes | train={train.count()} valid={valid.count()} test={test.count()}")

    mlflow.set_tracking_uri(S.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(S.MLFLOW_EXPERIMENT)
    client = MlflowClient(tracking_uri=S.MLFLOW_TRACKING_URI)

    models, params_map = candidate_models()
    results = {}
    pg_rows = []
    roc_data = {}
    trained_at = datetime.now(timezone.utc)

    for family, clf in models.items():
        print(f"[ml-train] entrainement {family}...")
        t_model = time.time()
        pipe = Pipeline(stages=build_preprocessing() + [clf])
        with mlflow.start_run(run_name=f"{family}_{datetime.now().strftime('%Y%m%d_%H%M%S')}") as run:
            run_id = run.info.run_id
            mlflow.log_params({"model_family": family, **params_map[family],
                               "train_rows": train.count(), "valid_rows": valid.count(),
                               "test_rows": test.count(), "split": "temporel 70/15/15",
                               "dataset": S.GOLD_TABLES["ml_availability_dataset"]})
            model = pipe.fit(train)
            fit_seconds = time.time() - t_model

            pred_valid = model.transform(valid).cache()
            m_valid = evaluate(pred_valid)
            pred_test = model.transform(test).cache()
            m_test = evaluate(pred_test)

            mlflow.log_metric("fit_seconds", round(fit_seconds, 2))
            for k, v in m_valid.items():
                if isinstance(v, (int, float)):
                    mlflow.log_metric(f"valid_{k}", v)
            for k, v in m_test.items():
                if isinstance(v, (int, float)):
                    mlflow.log_metric(f"test_{k}", v)
            mlflow.set_tags({"positive_class": "disponible_a_t+30min",
                             "selection_metric": "valid_auc_roc"})

            # Courbe ROC (test) pour comparaison
            pdf = pred_test.select("label", vector_to_array(F.col("probability"))[1].alias("score")).toPandas()
            fpr, tpr, _ = roc_curve(pdf["label"].values, pdf["score"].values)
            roc_data[family] = (fpr, tpr, m_test["auc_roc"])

            # Artifact modele + schema d'entree
            mlflow.spark.log_model(model, artifact_path="model")
            schema_path = os.path.join(FIG_DIR, f"_schema_{family}.json")
            with open(schema_path, "w", encoding="utf-8") as f:
                json.dump({"feature_cols": S.FEATURE_COLS, "categorical": S.CATEGORICAL_FEATURES,
                           "numeric": S.NUMERIC_FEATURES, "label": S.LABEL_COL, "threshold": 0.5}, f, indent=2)
            mlflow.log_artifact(schema_path)

            results[family] = {"run_id": run_id, "valid": m_valid, "test": m_test, "model": model,
                               "fit_seconds": fit_seconds}
            pg_rows.append({
                "run_id": run_id, "model_name": S.MLFLOW_MODEL_NAME, "model_family": family,
                "auc_roc": m_test["auc_roc"], "auc_pr": m_test["auc_pr"], "accuracy": m_test["accuracy"],
                "precision_available": m_test["precision_available"],
                "recall_available": m_test["recall_available"], "f1_available": m_test["f1_available"],
                "unavailable_precision": m_test["unavailable_precision"],
                "unavailable_recall": m_test["unavailable_recall"],
                "unavailable_f1": m_test["unavailable_f1"],
                "test_rows": m_test["test_rows"], "is_champion": False, "trained_at": trained_at,
            })
            print(f"[ml-train] {family}: valid_auc={m_valid['auc_roc']:.4f} test_auc={m_test['auc_roc']:.4f} "
                  f"(fit {fit_seconds:.1f}s)")

    # ------------------------- selection du champion ------------------------
    best_family = max(results, key=lambda f: results[f]["valid"]["auc_roc"])
    best = results[best_family]
    best_run_id = best["run_id"]
    model_uri = f"runs:/{best_run_id}/model"
    mv = mlflow.register_model(model_uri=model_uri, name=S.MLFLOW_MODEL_NAME)
    client.set_registered_model_alias(S.MLFLOW_MODEL_NAME, S.MLFLOW_MODEL_ALIAS, mv.version)
    client.set_model_version_tag(S.MLFLOW_MODEL_NAME, mv.version, "model_family", best_family)
    client.set_model_version_tag(S.MLFLOW_MODEL_NAME, mv.version, "threshold", "0.5")
    client.set_model_version_tag(S.MLFLOW_MODEL_NAME, mv.version, "selection_metric",
                                 f"valid_auc_roc={best['valid']['auc_roc']:.4f}")

    # Figures + artefacts sur le run champion
    roc_path = plot_roc(roc_data, best_family)
    cm_path = plot_confusion(best["test"])
    imp_path = plot_importance(best["model"], best_family, feature_names(best["model"]))
    with mlflow.start_run(run_id=best_run_id):
        for p in (roc_path, cm_path, imp_path):
            mlflow.log_artifact(p, artifact_path="evaluation")
        mlflow.set_tag("champion_alias", S.MLFLOW_MODEL_ALIAS)

    for r in pg_rows:
        r["is_champion"] = (r["run_id"] == best_run_id)
    log_run_to_pg(conn, pg_rows)

    summary = {
        "champion_family": best_family,
        "champion_run_id": best_run_id,
        "champion_version": str(mv.version),
        "threshold": 0.5,
        "dataset_rows": total_rows,
        "split": {"train": train.count(), "valid": valid.count(), "test": test.count(),
                  "cut_valid_slot_idx": t_val, "cut_test_slot_idx": t_test},
        "models": {fam: {"run_id": r["run_id"], "fit_seconds": round(r["fit_seconds"], 2),
                         "valid": r["valid"], "test": r["test"]} for fam, r in results.items()},
        "trained_at": trained_at.isoformat(),
    }
    with open(os.path.join(FIG_DIR, "ml_metrics.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    db.log_health(conn, "ml_train", "gold", "ml_availability_dataset", rows_in=total_rows,
                  rows_out=total_rows, latency_ms=int((time.time() - t0) * 1000), status="OK",
                  details={"champion": best_family, "version": str(mv.version),
                           "test_auc_roc": best["test"]["auc_roc"]})
    print(f"[ml-train] champion={best_family} version={mv.version} alias={S.MLFLOW_MODEL_ALIAS} "
          f"test_auc={best['test']['auc_roc']:.4f} | duree totale {time.time() - t0:.1f}s")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
