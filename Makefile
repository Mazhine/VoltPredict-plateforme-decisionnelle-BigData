# ===========================================================================
# VoltPredict — raccourcis d'exploitation (Windows : utiliser Git Bash/WSL,
# ou copier les commandes compose correspondantes)
# ===========================================================================
COMPOSE ?= docker compose
PY      := /opt/venv-jobs/bin/python
ROOT    := /opt/voltpredict

.PHONY: help build up bootstrap down clean ps logs shell-pg urls \
        job-ingest job-silver job-gold job-features job-train job-score \
        job-reconcile job-export job-catalog job-gx-silver job-gx-gold \
        dag-trigger dag-status streaming simulator reset-realtime

help:            ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[1m%-18s\033[0m %s\n", $$1, $$2}'

build:           ## Construit l'image voltpredict/stack
	$(COMPOSE) build

up:              ## Demarre la pile complete (premier lancement inclus)
	$(COMPOSE) up -d postgres minio kafka kafka-connect mlflow airflow
	$(COMPOSE) up bootstrap
	$(COMPOSE) up -d streaming simulator superset grafana

bootstrap:       ## Rejoue le bootstrap one-shot
	$(COMPOSE) run --rm --no-deps bootstrap

down:            ## Arrete les conteneurs (volumes conserves)
	$(COMPOSE) down

clean:           ## Arrete et supprime volumes et images locales du projet
	$(COMPOSE) down -v --remove-orphans

ps:              ## Etat des services
	$(COMPOSE) ps

logs:            ## Journaux de tous les services (suivi)
	$(COMPOSE) logs -f --tail 80

shell-pg:        ## Ouvre psql sur la base serving
	$(COMPOSE) exec postgres psql -U voltpredict -d serving

urls:            ## Rappelle les URLs et identifiants
	@echo "Airflow   http://localhost:8080  admin/admin"
	@echo "Superset  http://localhost:8088  admin/admin"
	@echo "Grafana   http://localhost:3000  admin/admin"
	@echo "MLflow    http://localhost:5000"
	@echo "MinIO     http://localhost:9001  minio/minio123"
	@echo "Connect   http://localhost:8083"

job-%:           ## Execute un job unitaire (ex: make job-train)
	@case "$*" in \
	  ingest)    s=jobs/batch/ingest_to_bronze.py ;; \
	  silver)    s=jobs/batch/build_silver.py ;; \
	  gold)      s=jobs/batch/build_gold.py ;; \
	  features)  s=jobs/ml/build_features.py ;; \
	  train)     s=jobs/ml/train.py ;; \
	  score)     s=jobs/ml/score.py ;; \
	  reconcile) s=jobs/batch/reconcile.py ;; \
	  export)    s=jobs/batch/export_serving.py ;; \
	  catalog)   s=jobs/governance/build_catalog.py ;; \
	  gx-silver) s="jobs/quality/run_gx.py --layer silver" ;; \
	  gx-gold)   s="jobs/quality/run_gx.py --layer gold" ;; \
	  *) echo "job inconnu: $*"; exit 1 ;; \
	esac; \
	$(COMPOSE) exec airflow $(PY) $(ROOT)/$$s

dag-trigger:     ## Declenche le DAG quotidien via l'API Airflow
	curl -s -u admin:admin -X POST http://localhost:8080/api/v1/dags/voltpredict_daily/dagRuns \
	  -H "Content-Type: application/json" -d '{"conf": {"triggered_by": "makefile"}}'

dag-status:      ## Etat des taches du dernier run
	curl -s -u admin:admin "http://localhost:8080/api/v1/dags/voltpredict_daily/dagRuns/~/taskInstances" \
	  | python -c "import json,sys; [print(f\"{t['task_id']:20s} {t['state']}\") for t in json.load(sys.stdin)['task_instances']]"

streaming:       ## Redemarre le pipeline temps reel
	$(COMPOSE) restart streaming

simulator:       ## Redemarre le simulateur OCPP
	$(COMPOSE) restart simulator

reset-realtime:  ## Purge le flux temps reel (Delta MinIO + serving) pour le rejouer
	$(COMPOSE) exec airflow env PYTHONPATH=$(ROOT) $(PY) $(ROOT)/docker/reset_realtime.py
	$(COMPOSE) exec postgres psql -U voltpredict -d serving -c "TRUNCATE serving.realtime_kpi_minute, serving.realtime_charger_status;"
