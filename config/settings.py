"""Configuration centrale de la plateforme VoltPredict.

Toutes les valeurs sont surchargeables par variables d'environnement afin de
pouvoir executer les memes jobs en local (tests) ou dans Docker Compose.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Stockage objet / lakehouse
# ---------------------------------------------------------------------------
LAKEHOUSE_ROOT = os.getenv("LAKEHOUSE_ROOT", "s3a://lakehouse").rstrip("/")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minio123")

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_USER = os.getenv("POSTGRES_USER", "voltpredict")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "voltpredict")
OPS_DB = os.getenv("OPS_DB", "ops")
SERVING_DB = os.getenv("SERVING_DB", "serving")

# ---------------------------------------------------------------------------
# Kafka / Debezium
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
CONNECT_URL = os.getenv("CONNECT_URL", "http://kafka-connect:8083")

TOPIC_CHARGER_STATUS = "ev.charger_status"
TOPIC_SESSION_EVENTS = "ev.session_events"
TOPIC_CDC_CHARGE_POINTS = "ops.public.charge_points"
TOPIC_CDC_TARIFFS = "ops.public.tariffs"
TOPIC_CDC_MAINTENANCE = "ops.public.maintenance_orders"
EV_TOPICS = [TOPIC_CHARGER_STATUS, TOPIC_SESSION_EVENTS]
CDC_TOPICS = [TOPIC_CDC_CHARGE_POINTS, TOPIC_CDC_TARIFFS, TOPIC_CDC_MAINTENANCE]

# ---------------------------------------------------------------------------
# MLflow
# ---------------------------------------------------------------------------
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MLFLOW_EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "voltpredict_availability")
MLFLOW_MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "voltpredict_availability")
MLFLOW_MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")

# ---------------------------------------------------------------------------
# Donnees / generation
# ---------------------------------------------------------------------------
PROJECT_ROOT = os.getenv("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DATA_DIR = os.getenv("DATA_DIR", os.path.join(PROJECT_ROOT, "data", "batch"))
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "540"))
N_STATIONS = int(os.getenv("N_STATIONS", "100"))
N_CHARGE_POINTS = int(os.getenv("N_CHARGE_POINTS", "400"))
N_SUBSCRIBERS = int(os.getenv("N_SUBSCRIBERS", "25000"))
RECON_OVERLAP_HOURS = int(os.getenv("RECON_OVERLAP_HOURS", "3"))
SIM_SPEED_FACTOR = float(os.getenv("SIM_SPEED_FACTOR", "60"))
SIM_HEARTBEAT_MINUTES = int(os.getenv("SIM_HEARTBEAT_MINUTES", "15"))

# ---------------------------------------------------------------------------
# Machine Learning (volontairement leger : ~300k lignes, 2 modeles)
# ---------------------------------------------------------------------------
ML_TRAIN_DAYS = int(os.getenv("ML_TRAIN_DAYS", "150"))        # fenetre de slots pour le dataset
ML_SAMPLE_PCT = int(os.getenv("ML_SAMPLE_PCT", "14"))         # % de slots echantillonnes
ML_OPERATING_HOURS = (6, 23)                                  # slots 06:00 -> 22:30
ML_TEST_FRACTION = 0.15
ML_VALID_FRACTION = 0.15
ML_RANDOM_SEED = int(os.getenv("ML_RANDOM_SEED", "42"))

# ---------------------------------------------------------------------------
# Sujets / noms de tables (chemins Delta)
# ---------------------------------------------------------------------------
BRONZE_TABLES = {
    "events_raw": "bronze/events_raw",
    "cdc_raw": "bronze/cdc_raw",
    "sessions_batch_raw": "bronze/sessions_batch_raw",
    "faults_batch_raw": "bronze/faults_batch_raw",
    "stations_batch_raw": "bronze/stations_batch_raw",
    "charge_points_batch_raw": "bronze/charge_points_batch_raw",
    "tariffs_batch_raw": "bronze/tariffs_batch_raw",
    "holidays_batch_raw": "bronze/holidays_batch_raw",
}

SILVER_TABLES = {
    "sessions_history": "silver/sessions_history",
    "fault_intervals": "silver/fault_intervals",
    "dim_stations": "silver/dim_stations",
    "dim_charge_points": "silver/dim_charge_points",
    "dim_tariffs": "silver/dim_tariffs",
    "holidays": "silver/holidays",
    "maintenance_orders": "silver/maintenance_orders",
    "charger_status_events": "silver/charger_status_events",
    "session_events": "silver/session_events",
    "quarantine_sessions": "silver/quarantine_sessions_history",
    "quarantine_charger_status": "silver/quarantine_charger_status_events",
    "quarantine_session_events": "silver/quarantine_session_events",
}

GOLD_TABLES = {
    "fact_sessions": "gold/fact_sessions",
    "dim_charge_point": "gold/dim_charge_point",
    "kpi_station_daily": "gold/kpi_station_daily",
    "station_hourly_usage": "gold/station_hourly_usage",
    "cube_usage": "gold/cube_usage",
    "ml_availability_dataset": "gold/ml_availability_dataset",
    "ml_scoring_features": "gold/ml_scoring_features",
    "predictions_latest": "gold/predictions_latest",
    "reconciliation_hourly": "gold/reconciliation_hourly",
    "charger_status_current": "gold/charger_status_current",
    "realtime_kpi_minute": "gold/realtime_kpi_minute",
    "reconciliation_summary": "gold/reconciliation_summary",
}

KAFKA_CHECKPOINT_ROOT = f"{LAKEHOUSE_ROOT}/_checkpoints"


def lake_path(relative: str) -> str:
    """Chemin complet d'une table Delta dans le lakehouse."""
    return f"{LAKEHOUSE_ROOT}/{relative}"


def bronze(key: str) -> str:
    return lake_path(BRONZE_TABLES[key])


def silver(key: str) -> str:
    return lake_path(SILVER_TABLES[key])


def gold(key: str) -> str:
    return lake_path(GOLD_TABLES[key])


# ---------------------------------------------------------------------------
# Features ML (construites dans jobs/ml/features.py, consommees par train.py)
# ---------------------------------------------------------------------------
CATEGORICAL_FEATURES = ["connector_type", "station_type", "city", "time_band"]
NUMERIC_FEATURES = [
    "power_kw",
    "station_nb_points",
    "price_per_kwh",
    "hour_sin",
    "hour_cos",
    "dow_sin",
    "dow_cos",
    "is_weekend",
    "is_holiday",
    "occupied_now",
    "station_occupied_count",
    "station_occupancy_rate",
    "station_sessions_24h",
    "sessions_last_2h",
    "sessions_last_24h",
    "sessions_last_7d",
    "energy_last_24h",
    "point_avg_duration_min",
    "point_avg_energy_kwh",
    "point_long_session_share",
    "faulted_now",
    "minutes_to_next_slot",
]
LABEL_COL = "label_available"
FEATURE_COLS = CATEGORICAL_FEATURES + NUMERIC_FEATURES
