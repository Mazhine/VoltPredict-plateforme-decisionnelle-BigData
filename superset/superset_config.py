"""Configuration Superset VoltPredict (base metadonnees Postgres, lecture serving)."""
import os

SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "voltpredict-secret-key-change-me-2026")
SQLALCHEMY_DATABASE_URI = os.getenv(
    "SUPERSET_METADATA_URI",
    "postgresql+psycopg2://voltpredict:voltpredict@postgres:5432/superset",
)

ROW_LIMIT = 20000
SUPERSET_WEBSERVER_PORT = 8088
SUPERSET_WEBSERVER_TIMEOUT = 180
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # reseau Docker local du TP
FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_RBAC": False,
}
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
SQLLAB_CTAS_NO_LIMIT = False
