"""DAG quotidien VoltPredict : pipeline batch complet (architecture Lambda).

Chaine de taches (chaque tache est un job Spark/Delta isole, executable aussi
a la main via /opt/venv-jobs/bin/python) :

  ingest_to_bronze -> build_silver -> gx_silver -> build_gold
    -> build_features -> train -> score -> gx_gold -> reconcile
    -> export_serving -> build_catalog

- Le volet speed (Kafka -> Bronze -> Silver -> Gold -> PostgreSQL) tourne en
  continu dans le conteneur `streaming`.
- La reconciliation Lambda (reconcile) compare les deux chemins sur les
  dernieres heures et alimente serving.reconciliation.
- Le declenchement initial est realise par bootstrap/bootstrap.py via l'API
  REST Airflow ; ensuite la planification est quotidienne (02:00 Europe/Paris).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

JOB_PY = "/opt/venv-jobs/bin/python"
ROOT = "/opt/voltpredict"

DEFAULT_ENV = {
    "PYTHONPATH": ROOT,
    "PYTHONUNBUFFERED": "1",
}

default_args = {
    "owner": "voltpredict",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}

with DAG(
    dag_id="voltpredict_daily",
    description="Pipeline batch VoltPredict : Bronze -> Silver -> GX -> Gold -> ML -> Scoring -> Reconciliation -> Serving -> Catalogue",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    tags=["voltpredict", "lambda-batch", "lakehouse", "mlops"],
    doc_md=__doc__,
) as dag:

    def job(task_id: str, script: str, env: dict | None = None, **kwargs) -> BashOperator:
        merged = {**DEFAULT_ENV, **(env or {})}
        env_prefix = " ".join(f"{k}={v}" for k, v in merged.items())
        return BashOperator(
            task_id=task_id,
            bash_command=f"{env_prefix} {JOB_PY} {ROOT}/{script}",
            append_env=False,
            **kwargs,
        )

    ingest_bronze = job("ingest_to_bronze", "jobs/batch/ingest_to_bronze.py")
    build_silver = job("build_silver", "jobs/batch/build_silver.py")
    gx_silver = job("gx_silver", "jobs/quality/run_gx.py", env={"GX_LAYERS": "silver"})
    build_gold = job("build_gold", "jobs/batch/build_gold.py")
    gx_gold = job("gx_gold", "jobs/quality/run_gx.py", env={"GX_LAYERS": "gold"})
    build_features = job("build_features", "jobs/ml/build_features.py")
    train = job("train", "jobs/ml/train.py", retries=1)
    score = job("score", "jobs/ml/score.py")
    reconcile = job("reconcile", "jobs/batch/reconcile.py")
    export_serving = job("export_serving", "jobs/batch/export_serving.py")
    build_catalog = job("build_catalog", "jobs/governance/build_catalog.py")

    # gx_gold est execute apres le scoring pour controler aussi le dataset ML
    # et les predictions (absents lors d'un premier run avant ces taches).
    ingest_bronze >> build_silver >> gx_silver >> build_gold \
        >> build_features >> train >> score >> gx_gold \
        >> reconcile >> export_serving >> build_catalog
