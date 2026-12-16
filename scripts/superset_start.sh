#!/usr/bin/env bash
# Initialisation + demarrage Superset (metadonnees dans Postgres base "superset")
set -e

echo "[superset] Migration de la base de metadonnees..."
superset db upgrade

echo "[superset] Creation de l'admin (idempotent)..."
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER:-admin}" \
  --firstname Admin --lastname VoltPredict \
  --email admin@voltpredict.local \
  --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true

echo "[superset] Initialisation des roles/permissions..."
superset init

echo "[superset] Provisionnement des datasets, graphiques et dashboard..."
python /opt/voltpredict/superset/init_superset.py || echo "[superset] ATTENTION: provisionnement partiel (voir logs ci-dessus)"

echo "[superset] Demarrage du serveur web sur :8088..."
exec gunicorn \
  --bind 0.0.0.0:8088 \
  --workers 2 \
  --timeout 180 \
  --limit-request-line 0 \
  --limit-request-field_size 0 \
  "superset.app:create_app()"
