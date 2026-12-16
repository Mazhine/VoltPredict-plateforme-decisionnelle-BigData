"""DAG de surveillance du volet temps reel (toutes les 5 minutes).

Verifie la fraicheur des tables `serving.realtime_*` et du journal
`serving.pipeline_health`, puis ecrit un controle `freshness_check` dans
pipeline_health (statut OK / WARN / ERROR). Le resultat est visible dans le
dashboard Grafana "Sante du pipeline".
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="voltpredict_streaming_watchdog",
    description="Surveillance de la fraicheur du flux temps reel VoltPredict (toutes les 5 min)",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={
        "owner": "voltpredict",
        "retries": 0,
        "execution_timeout": timedelta(minutes=2),
    },
    tags=["voltpredict", "lambda-speed", "monitoring"],
) as dag:
    check_freshness = BashOperator(
        task_id="check_freshness",
        bash_command=(
            "PYTHONPATH=/opt/voltpredict PYTHONUNBUFFERED=1 "
            "/opt/venv-jobs/bin/python /opt/voltpredict/jobs/monitoring/check_freshness.py"
        ),
        append_env=False,
    )
