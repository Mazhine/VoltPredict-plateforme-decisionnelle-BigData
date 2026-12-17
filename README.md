# VoltPredict — Predictive Big Data & ML Platform for EV Charger Availability

# VoltPredict — Anticiper la disponibilité des bornes de recharge

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Streaming-black?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-Batch_%26_Streaming-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion-00ADD4?logo=delta&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Serving_%26_Governance-336791?logo=postgresql&logoColor=white)
![Great Expectations](https://img.shields.io/badge/Great_Expectations-Data_Quality-FF6B6B?logo=ickeck&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-MLOps-0194E2?logo=mlflow&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Superset](https://img.shields.io/badge/Apache_Superset-BI-20A6C9?logo=apachesuperset&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-Real_Time_Observability-F46800?logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

**Auteur :** Mazine CHATER — **G1 IADATA** — **EMSI Moulay Youssef**
**Projet :** Processus Décisionnel BigData — Sujet B — Décembre 2026
**Dépôt :** [Mazhine/VoltPredict-plateforme-decisionnelle-BigData](https://github.com/Mazhine/VoltPredict-plateforme-decisionnelle-BigData)

An end-to-end, local-first Big Data and Machine Learning platform built for electric vehicle (EV) charging operations. VoltPredict ingests 18 months of historical charging sessions **and** real-time OCPP events and CDC streams, builds a three-tiered **Medallion Lakehouse** (Bronze / Silver / Gold) on Delta Lake, enforces data quality with Great Expectations, and trains lightweight Spark MLlib models to answer one operational question:

> **“Will this charging point be available to a driver in 30 minutes?”**

The whole stack (12 Docker services, batch + streaming, orchestration, MLOps, dashboards, catalog and GDPR register) runs locally with a single `docker compose up -d`.

---

## 💼 Business Impact

In a real EV charging network (100 stations, 400 charge points, 4 cities), operators know charger status **now**, never **in 30 minutes**. VoltPredict moves operations from *reactive monitoring* to *proactive anticipation*:

- **Reduced waiting time & lost sessions:** each charger receives a probability of availability at **t + 30 min**, enabling the operator and the driver to decide whether to go now or wait.
- **Proactive maintenance:** 7-day fault history and current occupancy patterns expose chargers at risk before drivers encounter them.
- **Revenue & energy optimization:** daily KPIs (673,625 sessions, 9.83 GWh, €4.80 M revenue, 11.2% average utilization) and multi-dimensional cubes reveal peak hours, under-used stations and high-margin time bands.
- **Trusted decisions:** every figure is traceable from the dashboard back to its source, quality-checked, documented in a metadata catalog, and framed by a GDPR register (pseudonymized `subscriber_key`, no nominative data in the lakehouse).
- **Lambda reliability:** batch and speed layers compute the same reality independently, and an hourly reconciliation reports the gap on the last 3 hours (`OK` = 0% gap).

---

## 🏗️ System Architecture

```mermaid
graph TD
    %% ---------- Sources ----------
    CSV[data-generator/generate_history.py<br/>18 months CSV exports] -->|Batch files| MinIO_RAW[(MinIO S3<br/>Raw CSV)]
    Ops[(PostgreSQL ops<br/>stations, charge points, tariffs, faults)] -->|WAL / CDC| Debezium[Debezium 2.5<br/>Kafka Connect]
    Sim[data-generator/simulator.py<br/>OCPP replay + live x60] -->|Kafka topics| Kafka[(Apache Kafka 3.8<br/>KRaft)]

    %% ---------- Ingestion ----------
    Debezium -->|ops.public.*| Kafka
    MinIO_RAW -->|Airflow ingest_to_bronze| Bronze[(Delta Lake Bronze<br/>raw tables)]
    Kafka -->|stream_pipeline.py| Bronze
    Kafka -->|ingest_to_bronze.py CDC| Bronze

    %% ---------- Silver / Quality ----------
    Bronze -->|build_silver.py<br/>typing, dedup, quarantine| Silver[(Delta Lake Silver<br/>sessions, dimensions, faults, events)]
    Silver -->|Great Expectations<br/>14 suites| GXSilver[Quality gate<br/>Silver]
    GXSilver -->|quality_results| Serving

    %% ---------- Gold / Analytics / ML ----------
    Silver -->|build_gold.py<br/>star schema + GROUPING SETS| Gold[(Delta Lake Gold<br/>fact_sessions, cube_usage, KPI)]
    Gold -->|build_features.py<br/>27 leak-free features| MLData[gold.ml_availability_dataset<br/>296,772 rows]
    MLData -->|train.py<br/>LogisticRegression + GBT| MLflow[(MLflow 2.14<br/>runs, metrics, champion alias)]
    MLflow -->|champion model| Score[score.py<br/>398 predictions t+30 min]
    Score --> Serving

    %% ---------- Reconciliation ----------
    Gold -->|reconcile.py<br/>batch vs speed last 3h| Serving
    Bronze -->|stream aggregates| Serving

    %% ---------- Serving & Governance ----------
    Serving[(PostgreSQL serving<br/>KPI, cube, predictions, quality, realtime)]
    Governance[(PostgreSQL governance<br/>catalog, lineage, RGPD register)]
    Serving -->|superset_ro SELECT| Superset[Apache Superset 3.1<br/>2 dashboards / 20 charts]
    Serving -->|grafana_ro SELECT| Grafana[Grafana 11.1<br/>2 dashboards / 22 panels]
    Serving -->|build_catalog.py| Governance

    %% ---------- Orchestration ----------
    Airflow[Apache Airflow 2.9<br/>daily DAG + 5-min watchdog] -.->|orchestrates| Bronze
    Airflow -.->|orchestrates| Gold
    Airflow -.->|orchestrates| MLflow

    classDef bronze fill:#cd7f32,stroke:#333,stroke-width:1px,color:#fff;
    classDef silver fill:#c0c0c0,stroke:#333,stroke-width:1px,color:#000;
    classDef gold fill:#ffd700,stroke:#333,stroke-width:1px,color:#000;
    classDef stream fill:#e25a1c,stroke:#333,stroke-width:1px,color:#fff;
    classDef ml fill:#0194e2,stroke:#333,stroke-width:1px,color:#fff;
    classDef bi fill:#20a6c9,stroke:#333,stroke-width:1px,color:#fff;

    class Bronze bronze;
    class Silver silver;
    class Gold gold;
    class Kafka,Debezium,Sim stream;
    class MLflow,Score ml;
    class Superset,Grafana bi;
```

**Why Lambda rather than Kappa?** The CSV exports are the source of truth for 18 months of history; replaying months of Kafka would cost more and add no value. Batch handles the complete history, training, cubes and incident recovery; speed serves the operational “now or wait” decision. An hourly reconciliation compares both paths on the last 3 hours and publishes an `OK` / `WARN` / `ALERT` status.

---

## 🛠️ Technology Stack

### 1. Ingestion, Batch + Streaming + CDC
* **Apache Kafka 3.8 (KRaft):** topics `ev.charger_status` and `ev.session_events` (3 partitions) receive real-time OCPP status heartbeats and session start/end events; `ops.public.*` carries CDC events.
* **Debezium 2.5 / Kafka Connect:** logical replication from the operational PostgreSQL `ops` database (stations, charge points, tariffs, maintenance orders) with `unwrap` transforms and `__op` / `__source_lsn` audit metadata.
* **Data generator & simulator (`data-generator/`):** deterministic generation of 18 months of synthetic data (100 stations, 400 charge points, 25,000 pseudonymized subscribers, 675,646 raw session rows), and a live simulator replaying the last 3 hours then emitting live events ×60 for demos.
* **Idempotent ingestion:** Bronze writes carry `_batch_id`, `_ingested_at`, `_source_file` and are safe to rerun.

### 2. Processing & Storage (Medallion Architecture on Delta Lake)
* **Bronze (`jobs/batch/ingest_to_bronze.py`, `jobs/streaming/stream_pipeline.py`):** raw Delta tables for CSV extracts and Kafka micro-batches (events, CDC).
* **Silver (`jobs/batch/build_silver.py`):** typed, deduplicated sessions; conformed dimensions (`dim_stations`, `dim_charge_points`, `dim_tariffs`, `holidays`, `fault_intervals`); 2,020 invalid rows routed to quarantine tables.
* **Great Expectations 0.18 (`jobs/quality/run_gx.py`):** 14 declarative suites in `expectations/suites.yml`, blocking critical suites, JSON report in `docs/quality/quality_report.json` and `serving.quality_results`.
* **Gold (`jobs/batch/build_gold.py`):** star schema (`fact_sessions`, `dim_charge_point`, `station_hourly_usage`, `kpi_station_daily`) and the analytical cube `cube_usage` built with Spark SQL `GROUPING SETS` across city × station × power class × time band × day type.
* **Delta Lake 3.2 on MinIO (S3):** ACID tables, schema enforcement, time travel and idempotent `MERGE` operations.
* **PostgreSQL 16:** `serving` schema for BI-ready tables (KPI, cube, predictions, reconciliation, quality, real-time) and `governance` schema for catalog and GDPR register.

### 3. Orchestration, Machine Learning & BI
* **Apache Airflow 2.9 (LocalExecutor):** daily DAG `voltpredict_daily` with 11 chained tasks, retries, 02:00 Europe/Paris schedule, `catchup=False`; a second DAG `voltpredict_streaming_watchdog` checks real-time freshness every 5 minutes.
* **Spark MLlib (`jobs/ml/`):** leak-free feature engineering (27 features, temporal split 70/15/15), `LogisticRegression` baseline and `GBTClassifier` champion; scoring pipeline writes one probability per charge point for the next 30-minute slot.
* **MLflow 2.14 (`mlflow` service):** experiment `voltpredict_availability`, parameters, metrics, ROC / confusion / feature-importance artefacts, model registry with the `champion` alias; model metrics exported to `serving.model_metrics`.
* **Apache Superset 3.1:** 2 dashboards and 20 charts provisioned **as code** (`superset/init_superset.py`): network steering (KPI cards, cube charts, city ranking, station top, risk distribution) and governance (model performance, runs, reconciliation, quality controls, catalog, GDPR).
* **Grafana 11.1:** 2 dashboards and 22 panels provisioned by files: real-time network state (chargers available / charging / faulted, OCPP events, energy per minute, risk) and pipeline health (freshness, latencies, volumes, quality results, reconciliation).

### 4. Observability, Quality & Governance
* **Great Expectations:** blocking quality gates at Silver and Gold; every run is stored in `serving.quality_results` and surfaced in Grafana and Superset.
* **Monitoring watchdog (`jobs/monitoring/check_freshness.py`):** checks event freshness (< 600 s OK, < 1800 s WARN) and writes to `serving.pipeline_health`.
* **Catalog & lineage (`jobs/governance/build_catalog.py`, `governance/catalog.yml`):** ~40 tables, owners, classification, retention policy, row counts / sizes via `DESCRIBE DETAIL`, lineage edges; published to `governance.*` and `docs/CATALOG.md`.
* **GDPR (`governance/rgpd.yml`, `docs/GOUVERNANCE_RGPD.md`):** 5 processing records, legal bases, retention, access matrix, risk analysis, and Article 22 stance (the score is decision support, never an automated refusal).
* **Least privilege:** BI tools read only through `superset_ro` / `grafana_ro` (`SELECT`), the lakehouse is not exposed to BI, nominative subscriber data never enters Bronze/Silver/Gold.

---

## 🤖 MLOps Pipeline — Model Training

The prediction target is `label_available` at **t + 30 minutes** for each `(charge point, 30-min slot)` pair. `build_features.py` builds the grid over the last 150 days and applies a deterministic 14% hash sample, producing **296,772 rows** in `gold.ml_availability_dataset`.

### Features Used (27 leak-free features — only data available at time t)

| Family | Features |
|---|---|
| Cyclic time | `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos`, `is_weekend`, `is_holiday` |
| Charger & station | `power_kw`, `connector_type`, `station_type`, `city`, `station_nb_points`, `price_per_kwh`, `time_band` |
| Instant occupancy | `occupied_now`, `station_occupied_count`, `station_occupancy_rate` |
| Usage history | `station_sessions_24h`, `sessions_last_2h`, `sessions_last_24h`, `sessions_last_7d`, `energy_last_24h` |
| Charger behaviour | `point_avg_duration_min`, `point_avg_energy_kwh`, `point_long_session_share` |
| Incidents | `faulted_now`, `minutes_to_next_slot` |

> **Leakage control:** a first iteration used the status at slot `t+1` as a feature and produced an artificially near-1 AUC. Every feature is now computed strictly from information available at time `t` with past-only windows (2 h / 24 h / 7 d). The split is **temporal** (70% train, 15% validation, 15% test), never random, to avoid leaking neighbouring slots.

### Models & Protocol
* **Logistic Regression** (`maxIter=60`, `regParam=0.05`) — interpretable baseline after `StringIndexer`, `OneHotEncoder` and `VectorAssembler`.
* **GBTClassifier** (`maxIter=30`, `maxDepth=5`) — captures non-linear interactions (hour × occupancy) while staying lightweight for local Docker.
* **Champion promotion:** the best validation AUC is registered in MLflow and aliased `champion`; `score.py` loads that alias to score the 398 active charge points.

### Latest Run Results

| Model | Split | AUC-ROC | AUC-PR | Accuracy | F1 (unavailable) |
|---|---|---:|---:|---:|---:|
| Logistic Regression | Validation | 0.8443 | 0.9451 | 0.8791 | 0.6658 |
| Logistic Regression | **Test** | 0.8458 | 0.9489 | 0.8836 | 0.6613 |
| **GBTClassifier (champion)** | Validation | 0.8655 | 0.9529 | 0.8875 | 0.6852 |
| **GBTClassifier (champion)** | **Test** | **0.8675** | **0.9564** | **0.8932** | **0.6856** |

* **Top features:** `point_avg_duration_min` (~0.68 importance), then `station_sessions_24h`, `station_type`, `station_occupancy_rate`.
* **Validation → test gap:** +0.0019 AUC (no overfitting).
* **Current scoring output:** 398 active charge points, probabilities in 0.81–0.93, mapped to documented risk tiers in `jobs/ml/score.py` (HIGH < 0.50, MEDIUM 0.50–0.75, LOW ≥ 0.75 — all LOW in the current synthetic snapshot, consistent with docs and explained during the demo).
* **Operational note:** the full daily DAG runs in ~14 minutes on local Docker (Spark `local[4]`), dominated by MLflow model logging.

---

## 📡 Batch, Streaming and CDC Flows

### Batch DAG — `voltpredict_daily` (11 tasks)

```
ingest_to_bronze → build_silver → gx_silver → build_gold
  → build_features → train → score → gx_gold
  → reconcile → export_serving → build_catalog
```

| Task | Purpose |
|---|---|
| `ingest_to_bronze` | Load CSV extracts + Kafka CDC events into Delta Bronze |
| `build_silver` | Clean, type, deduplicate sessions; quarantine bad rows; merge CDC dimensions |
| `gx_silver` | Run Great Expectations Silver suites and persist results |
| `build_gold` | Star schema, daily station KPIs, Spark SQL `GROUPING SETS` cube |
| `build_features` | Materialize the leak-free ML dataset (`gold.ml_availability_dataset`) |
| `train` | Train LR + GBT, log to MLflow, promote `champion`, export metrics |
| `score` | Score active charge points at t+30 min and publish predictions |
| `gx_gold` | Quality controls on Gold datasets and predictions |
| `reconcile` | Compare batch vs speed sessions and energy over the last 3 hours |
| `export_serving` | Publish Gold tables to PostgreSQL `serving` |
| `build_catalog` | Publish metadata catalog, lineage, retention and GDPR register |

### Real-Time Path

| Topic / Stream | Producer | Consumer | Purpose |
|---|---|---|---|
| `ev.charger_status` | `simulator.py` | `stream_pipeline.py` | OCPP heartbeat and status changes (available / charging / faulted) |
| `ev.session_events` | `simulator.py` | `stream_pipeline.py` | Session start / end events |
| `ops.public.*` | Debezium | `stream_pipeline.py` + batch CDC | Reference data changes from the operational database |

* **Streaming tables:** `silver.charger_status_events`, `silver.session_events`, `serving.realtime_charger_status`, `serving.realtime_kpi_minute`.
* **Reconciliation:** 3 hours compared, 0% gap on sessions and energy (`serving.reconciliation`, status `OK`).
* **Watchdog:** `voltpredict_streaming_watchdog` every 5 minutes → `freshness_check = OK` (~16 s freshness at validation time).
* **Demo note:** the simulator runs live events accelerated ×60, so the 15-minute energy panel in Grafana is intentionally amplified; historical replay keeps original timestamps for reconciliation.

---

## ⚙️ Prerequisites & Installation

* **Docker Engine** with **Docker Compose v2** (Docker Desktop with WSL2 on Windows recommended).
* About **21 GB RAM allocated to Docker** (the full stack uses ~4 GB at rest; Spark training is the peak).
* No local Python required to run the platform: all jobs run in the single image `voltpredict/stack:latest` (~7.1 GB).
* Optional for documentation regeneration: Python 3.10+ with `python-docx`, `python-pptx`, `pymupdf`; LibreOffice for PDF export.

```bash
git clone https://github.com/Mazhine/VoltPredict-plateforme-decisionnelle-BigData.git
cd VoltPredict-plateforme-decisionnelle-BigData
cp .env.example .env          # optional: defaults are provided
docker compose up -d
```

`docker compose up -d` starts the 12 services (10 long-running + 2 one-shot: `minio-init` and `bootstrap`). The `bootstrap` job waits for databases and Kafka, creates buckets, generates data if missing, seeds `ops`, creates topics and the Debezium connector, triggers `voltpredict_daily` and waits for its first successful run. Then `streaming`, `simulator`, `superset` and `grafana` start.

---

## 🚀 Execution & Command Reference

### Start the Infrastructure
```bash
docker compose up -d
docker compose ps        # 10 long-running services up/healthy (+ 2 one-shot completed)
```

### Useful Make Targets
```bash
make urls                # print service URLs and credentials
make dag-trigger         # trigger voltpredict_daily once
make dag-status          # show last DAG runs
make reset-realtime      # purge real-time Delta paths + serving tables to replay the demo
```

### Run a Job Manually (inside the Airflow container)
```bash
docker compose exec airflow sh -c "PYTHONPATH=/opt/voltpredict PYTHONUNBUFFERED=1 \
  /opt/venv-jobs/bin/python /opt/voltpredict/jobs/ml/score.py"
docker compose exec airflow sh -c "PYTHONPATH=/opt/voltpredict PYTHONUNBUFFERED=1 \
  /opt/venv-jobs/bin/python /opt/voltpredict/jobs/ml/train.py"
```

### Streaming Operations
```bash
# Check Debezium connector state (RUNNING)
curl -s http://localhost:8083/connectors/voltpredict-ops-cdc/status

# Inspect Kafka topics
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### Reset the Real-Time Demo Stream
```bash
docker compose exec airflow env PYTHONPATH=/opt/voltpredict /opt/venv-jobs/bin/python \
  /opt/voltpredict/docker/reset_realtime.py
docker compose exec postgres psql -U voltpredict -d serving -c \
  "TRUNCATE serving.realtime_kpi_minute, serving.realtime_charger_status;"
```

### Stop / Clean
```bash
docker compose stop           # stop containers, keep data
docker compose down           # remove containers and network, keep named volumes
# To reclaim memory on Windows: wsl --shutdown (stops Docker Desktop WSL distro)
```

### Regenerate Documentation and PDFs
```bash
python docs/make_docs.py      # Markdown → .docx deliverables
python docs/make_slides.py    # SOUTENANCE.md → SOUTENANCE.pptx
# Then export .docx/.pptx to PDF with LibreOffice (see docs/pdf/ for the delivered PDFs)
```

---

## 🌐 Web Interfaces & Credentials

| Service | URL | Username | Password | Purpose |
|---|---|---|---|---|
| **Apache Airflow** | [localhost:8080](http://localhost:8080) | `admin` | `admin` | DAG orchestration, task logs |
| **Apache Superset** | [localhost:8088](http://localhost:8088) | `admin` | `admin` | Business dashboards (batch) + governance |
| **Grafana** | [localhost:3000](http://localhost:3000) | `admin` | `admin` | Real-time network + pipeline health |
| **MLflow** | [localhost:5000](http://localhost:5000) | — | — | Experiments, runs, model registry (`champion`) |
| **MinIO Console** | [localhost:9001](http://localhost:9001) | `minio` | `minio123` | S3 lakehouse buckets (`bronze/`, `silver/`, `gold/`) |
| **Kafka Connect** | [localhost:8083](http://localhost:8083) | — | — | Debezium connector status / REST API |
| **PostgreSQL** | `localhost:5432` | `voltpredict` | `voltpredict` | Databases `ops`, `serving`, `governance` |

> BI read-only accounts: `superset_ro` and `grafana_ro` (`SELECT` only). Change default passwords before any shared deployment.

---

## 📁 Repository Structure

| File / Directory | Role |
|---|---|
| `docker-compose.yml` | Orchestrates the 12 services (image unique `voltpredict/stack`) |
| `docker/Dockerfile` | Single image with Spark, Airflow, MLflow client, GX, Superset, ML deps |
| `config/settings.py` | Central configuration (paths, buckets, timestamps, ML parameters) |
| `bootstrap/bootstrap.py` | One-shot bootstrap: buckets, data, topics, connector, first DAG run |
| `data-generator/generate_history.py` | Synthetic 18-month history generator (540 days, 100 stations, 400 chargers) |
| `data-generator/seed_ops_db.py` | Seeds operational PostgreSQL `ops` (source of CDC) |
| `data-generator/simulator.py` | Replays last 3 h then emits live OCPP events to Kafka (×60) |
| `debezium/connector_postgres.json` | Debezium PostgreSQL connector definition (`voltpredict-ops-cdc`) |
| `jobs/batch/ingest_to_bronze.py` | CSV + CDC ingestion into Delta Bronze |
| `jobs/batch/build_silver.py` | Typing, dedup, quarantine, conformed dimensions (`MERGE` from CDC) |
| `jobs/batch/build_gold.py` | Star schema, `kpi_station_daily`, `cube_usage` (`GROUPING SETS`) |
| `jobs/batch/reconcile.py` | Batch vs speed reconciliation over the last 3 hours |
| `jobs/batch/export_serving.py` | Export Gold tables to PostgreSQL `serving` |
| `jobs/streaming/stream_pipeline.py` | Spark Structured Streaming: Kafka → Bronze → Silver → serving |
| `jobs/quality/run_gx.py` + `expectations/suites.yml` | Great Expectations suites (Silver and Gold) |
| `jobs/ml/features.py` + `build_features.py` | 27 leak-free features, deterministic sampling (`ml_availability_dataset`) |
| `jobs/ml/train.py` | Trains LR + GBT, logs MLflow, promotes `champion` |
| `jobs/ml/score.py` | Scores charge points at t+30 min into `serving.predictions_latest` |
| `jobs/governance/build_catalog.py` | Metadata catalog, lineage, retention, access matrix |
| `jobs/monitoring/check_freshness.py` | Real-time freshness watchdog → `serving.pipeline_health` |
| `airflow/dags/voltpredict_daily.py` | Main daily DAG (11 tasks, 02:00 Europe/Paris) |
| `airflow/dags/voltpredict_streaming_watchdog.py` | 5-minute streaming freshness watchdog |
| `superset/init_superset.py` + `superset_config.py` | Superset provisioning as code (9 datasets, 20 charts, 2 dashboards) |
| `grafana/provisioning/` + `grafana/dashboards/` | Grafana datasource and 2 dashboards (22 panels) |
| `governance/catalog.yml` + `rgpd.yml` | Declarative catalog, retention policy, GDPR register |
| `postgres/init/` | Databases, roles, `ops` schema, grants |
| `docker/reset_realtime.py` | Targeted purge of real-time Delta paths and serving tables |
| `docs/` | Technical report, soutenance, proposition, GDPR, demo, architecture, catalog |
| `docs/pdf/` | Delivered PDFs (personalized, ready for submission) |
| `docs/figures/` | Architecture, ROC, confusion matrix, feature importance, dashboard captures |
| `Makefile` | Shortcuts: `urls`, `dag-trigger`, `dag-status`, `reset-realtime`, … |

---

## 📚 Documentation & Deliverables

| Deliverable | File |
|---|---|
| Fiche proposition (1 page) | `docs/FICHE_PROPOSITION.md` · `docs/pdf/01_Fiche_proposition_VoltPredict_CHATER_Mazine.pdf` |
| Rapport technique (20 pages) | `docs/RAPPORT_TECHNIQUE.md` · `docs/pdf/02_Rapport_technique_VoltPredict_CHATER_Mazine.pdf` |
| Support de soutenance (13 slides) | `docs/SOUTENANCE.md` · `docs/SOUTENANCE.pptx` · `docs/pdf/03_Soutenance_VoltPredict_CHATER_Mazine.pdf` |
| Fiche de contribution | `docs/FICHE_CONTRIBUTION.md` · `docs/pdf/04_Fiche_contribution_VoltPredict_CHATER_Mazine.pdf` |
| Gouvernance & RGPD | `docs/GOUVERNANCE_RGPD.md` · `docs/pdf/05_Gouvernance_RGPD_VoltPredict_CHATER_Mazine.pdf` |
| Scénario de démonstration | `docs/DEMO.md` · `docs/pdf/06_Scenario_demonstration_VoltPredict_CHATER_Mazine.pdf` |
| Architecture de référence | `docs/ARCHITECTURE.md` · `docs/pdf/07_Architecture_VoltPredict_CHATER_Mazine.pdf` |
| Catalogue de données | `docs/CATALOG.md` · `docs/pdf/08_Catalogue_donnees_VoltPredict_CHATER_Mazine.pdf` |
| Guide d'utilisation détaillé (FR) | `docs/GUIDE_UTILISATION.md` |

---

## ✅ Validation Summary

| Check | Result |
|---|---|
| DAG `voltpredict_daily` | 11/11 tasks `success` (~14 min) |
| Lakehouse volumes | 673,625 valid sessions, 100 stations, 400 charge points (398 active), 246 faults |
| Quality gates | Silver + Gold suites green; report in `docs/quality/quality_report.json` |
| Debezium CDC | connector `voltpredict-ops-cdc` RUNNING |
| Real-time streaming | 398 charge points tracked, minute aggregates live in Grafana |
| Lambda reconciliation | 3 hours batch = stream (0% gap, status `OK`) |
| Champion model | GBT — test AUC-ROC 0.8675, AUC-PR 0.9564, accuracy 0.8932 |
| Scoring | 398 predictions at t+30 min |
| Dashboards | Superset 2 dashboards / 20 charts, Grafana 2 dashboards / 22 panels |
| Governance | ~40 cataloged tables, lineage, retention, 5 GDPR processing records |

---

## ⚠️ Known Limitations & Perspectives

* **Synthetic data:** the network and all volumes are generated for reproducibility; the live simulator is accelerated ×60.
* **Single broker / local Spark:** Kafka KRaft single node, Spark `local[4]`; production would use 3 brokers, a Spark cluster, a Schema Registry and Ranger / Lake Formation.
* **Single horizon:** only t+30 min; the feature pipeline is reusable for 15 / 60 min.
* **Batch scoring:** predictions are refreshed by the DAG (15-min cadence in production would come with a FastAPI inference service).
* **Retention purge:** policies are declared and documented; automated purge is a planned DAG task.
* **All current predictions are LOW risk:** probabilities range 0.81–0.93, so the risk distribution chart shows a single bar; this is expected with the synthetic snapshot and explained in the demo.

---

## 👤 Author

**Mazine CHATER**
G1 IADATA — EMSI Moulay Youssef
Projet *Processus Décisionnel BigData* — Sujet B — Décembre 2026
Dépôt GitHub : <https://github.com/Mazhine/VoltPredict-plateforme-decisionnelle-BigData>
