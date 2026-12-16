#!/usr/bin/env bash
# Demarrage Airflow (LocalExecutor) : migration DB, admin, scheduler + webserver
set -e

echo "[airflow] Migration de la base de metadonnees..."
airflow db migrate

echo "[airflow] Creation de l'utilisateur admin (idempotent)..."
airflow users create \
  --username "${AIRFLOW_USER:-admin}" \
  --password "${AIRFLOW_PASSWORD:-admin}" \
  --firstname Admin --lastname VoltPredict \
  --role Admin --email admin@voltpredict.local || true

echo "[airflow] Demarrage du scheduler..."
airflow scheduler &
SCHED_PID=$!

echo "[airflow] Demarrage du webserver..."
airflow webserver &
WEB_PID=$!

trap 'kill $SCHED_PID $WEB_PID 2>/dev/null; exit 0' TERM INT
wait -n $SCHED_PID $WEB_PID
