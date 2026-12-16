#!/usr/bin/env python3
"""Bootstrap one-shot de la plateforme VoltPredict.

Etapes (idempotentes) :
  1. Attente des services (MinIO, Kafka, Connect, MLflow, Airflow)
  2. Creation des buckets S3 (lakehouse, mlflow)
  3. Generation du jeu de donnees historique (si absent / force)
  4. Seed de la base operationnelle `ops` (Postgres)
  5. Creation des topics Kafka + enregistrement du connecteur Debezium
  6. Declenchement du DAG Airflow `voltpredict_daily` et attente de la fin
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime

import boto3
import requests
from botocore.client import Config
from confluent_kafka.admin import AdminClient, NewTopic

PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/voltpredict")
DATA_DIR = os.getenv("DATA_DIR", os.path.join(PROJECT_ROOT, "data", "batch"))
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minio")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minio123")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
CONNECT_URL = os.getenv("CONNECT_URL", "http://kafka-connect:8083").rstrip("/")
MLFLOW_URL = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://airflow:8080").rstrip("/")
AIRFLOW_USER = os.getenv("AIRFLOW_USER", "admin")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "admin")
DAG_ID = "voltpredict_daily"


def log(msg: str):
    print(f"[bootstrap {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def wait_for(name: str, fn, timeout: int = 300, delay: float = 3.0):
    start = time.time()
    last = None
    while time.time() - start < timeout:
        try:
            res = fn()
            if res:
                log(f"{name} pret ({int(time.time() - start)}s)")
                return res
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(delay)
    raise RuntimeError(f"Timeout en attendant {name}: {last}")


def create_buckets():
    s3 = boto3.client(
        "s3", endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER, aws_secret_access_key=MINIO_PASSWORD,
        config=Config(signature_version="s3v4"), region_name="us-east-1",
    )
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    for bucket in ("lakehouse", "mlflow"):
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
            log(f"Bucket S3 cree: {bucket}")
    return True


def minio_ready():
    return create_buckets()


def kafka_ready():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    md = admin.list_topics(timeout=5)
    return md is not None


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    existing = set(md.topics.keys())
    wanted = ["ev.charger_status", "ev.session_events", "ops.public.charge_points",
              "ops.public.tariffs", "ops.public.maintenance_orders", "connect_configs",
              "connect_offsets", "connect_statuses"]
    new_topics = [NewTopic(t, num_partitions=3, replication_factor=1) for t in wanted if t not in existing]
    if new_topics:
        fs = admin.create_topics(new_topics)
        for t, f in fs.items():
            try:
                f.result(timeout=10)
                log(f"Topic cree: {t}")
            except Exception as exc:  # noqa: BLE001
                log(f"Topic {t}: {exc}")
    return True


def connect_ready():
    r = requests.get(f"{CONNECT_URL}/connectors", timeout=5)
    return r.status_code == 200


def mlflow_ready():
    r = requests.get(f"{MLFLOW_URL}/health", timeout=5)
    return r.status_code == 200


def airflow_ready():
    r = requests.get(f"{AIRFLOW_URL}/health", timeout=5)
    return r.status_code == 200


def register_connector():
    with open(os.path.join(PROJECT_ROOT, "debezium", "connector_postgres.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    name = cfg["name"]
    r = requests.get(f"{CONNECT_URL}/connectors/{name}/status", timeout=10)
    if r.status_code != 200:
        resp = requests.post(f"{CONNECT_URL}/connectors", json=cfg, timeout=30)
        if resp.status_code not in (200, 201, 409):
            raise RuntimeError(f"Echec creation connecteur: {resp.status_code} {resp.text[:500]}")
        log(f"Connecteur Debezium enregistre: {name} ({resp.status_code})")
    else:
        log(f"Connecteur Debezium deja present: {name}")

    def is_running():
        st = requests.get(f"{CONNECT_URL}/connectors/{name}/status", timeout=10).json()
        conn_state = st.get("connector", {}).get("state")
        task_states = [t.get("state") for t in st.get("tasks", [])]
        if conn_state == "RUNNING" and task_states and all(s == "RUNNING" for s in task_states):
            return True
        if conn_state == "FAILED":
            raise RuntimeError(f"Connecteur FAILED: {json.dumps(st)[:800]}")
        return False

    wait_for("Connecteur Debezium RUNNING", is_running, timeout=120, delay=2)
    return True


def ensure_data(force: bool = False):
    meta_path = os.path.join(DATA_DIR, "meta.json")
    need = force or not os.path.exists(os.path.join(DATA_DIR, "sessions_history.csv")) or not os.path.exists(meta_path)
    if not need:
        try:
            with open(meta_path, encoding="utf-8") as f:
                meta = json.load(f)
            age_h = (datetime.now() - datetime.fromisoformat(meta["now"])).total_seconds() / 3600.0
            if age_h > 12:
                need = True
                log(f"Donnees historiques trop anciennes ({age_h:.1f}h) -> regeneration")
        except Exception:  # noqa: BLE001
            need = True
    if need:
        log("Generation du jeu de donnees historique...")
        script = os.path.join(PROJECT_ROOT, "data-generator", "generate_history.py")
        res = subprocess.run([sys.executable, script, "--out-dir", DATA_DIR], check=True,
                             env={**os.environ, "PYTHONUNBUFFERED": "1"})
        log(f"Generation terminee (code {res.returncode})")
    else:
        log("Jeu de donnees historique deja present -> reutilisation")
    with open(meta_path, encoding="utf-8") as f:
        meta = json.load(f)
    log(f"Meta donnees: now={meta['now']} sessions={meta['counts']['sessions_clean']} "
        f"replay_events={meta['counts']['replay_events']}")
    return meta


def seed_ops(force: bool = False):
    script = os.path.join(PROJECT_ROOT, "data-generator", "seed_ops_db.py")
    cmd = [sys.executable, script, "--data-dir", DATA_DIR]
    if force:
        cmd.append("--force")
    res = subprocess.run(cmd, check=True, capture_output=True, text=True,
                         env={**os.environ, "PYTHONUNBUFFERED": "1"})
    log(f"Seed ops: {res.stdout.strip().splitlines()[-1] if res.stdout.strip() else 'ok'}")
    return True


def _active_run_id(auth) -> str | None:
    """Retourne l'identifiant d'un run deja en cours ou en file, s'il existe."""
    try:
        r = requests.get(
            f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns",
            params=[("state", "running"), ("state", "queued"), ("limit", "1")],
            auth=auth, timeout=10,
        )
        if r.status_code == 200:
            runs = r.json().get("dag_runs", [])
            if runs:
                return runs[0]["dag_run_id"]
    except Exception:  # noqa: BLE001
        pass
    return None


def trigger_dag_and_wait(timeout: int = 1800):
    auth = (AIRFLOW_USER, AIRFLOW_PASSWORD)
    log("Attente du parsing du DAG par Airflow...")

    def dag_exists():
        r = requests.get(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}", auth=auth, timeout=10)
        return r.status_code == 200

    wait_for(f"DAG {DAG_ID} visible", dag_exists, timeout=180, delay=3)

    # Le scheduler cree immediatement un run pour l'intervalle courant des que le
    # DAG est actif : on le reutilise au lieu d'empiler un second run complet.
    run_id = _active_run_id(auth)
    if run_id:
        log(f"Run deja en cours reutilise: run_id={run_id}")
    else:
        payload = {"conf": {"triggered_by": "bootstrap", "generated_at": datetime.now().isoformat()}}
        r = requests.post(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns", json=payload, auth=auth, timeout=30)
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Echec declenchement DAG: {r.status_code} {r.text[:500]}")
        run_id = r.json()["dag_run_id"]
        log(f"DAG declenche: run_id={run_id} (peut prendre plusieurs minutes au 1er lancement)")
    start = time.time()
    while time.time() - start < timeout:
        rr = requests.get(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns/{run_id}", auth=auth, timeout=10)
        state = rr.json().get("state")
        if state == "success":
            log(f"DAG termine avec succes en {int(time.time() - start)}s")
            return True
        if state in ("failed", "upstream_failed"):
            raise RuntimeError(f"DAG en echec (state={state}). Consulter http://localhost:8080 (admin/admin)")
        time.sleep(5)
    raise RuntimeError("Timeout en attendant la fin du DAG Airflow")


def run_job(name: str, script_rel: str, extra_env: dict | None = None):
    script = os.path.join(PROJECT_ROOT, script_rel)
    log(f"Execution {name}...")
    res = subprocess.run([sys.executable, script], check=True, env={**os.environ, **(extra_env or {})})
    return res


def main():
    log("=== Bootstrap VoltPredict ===")
    wait_for("MinIO", minio_ready)
    wait_for("Kafka", kafka_ready)
    wait_for("Kafka Connect", connect_ready)
    wait_for("MLflow", mlflow_ready)
    wait_for("Airflow", airflow_ready, timeout=360)

    ensure_topics()

    meta = ensure_data(force=os.getenv("FORCE_REGENERATE", "false").lower() in ("1", "true", "yes"))
    seed_ops(force=os.getenv("FORCE_SEED", "false").lower() in ("1", "true", "yes"))
    register_connector()

    run_job("catalogue gouvernance (init)", "jobs/governance/build_catalog.py")

    if os.getenv("BOOTSTRAP_TRIGGER_DAG", "true").lower() in ("1", "true", "yes"):
        if os.getenv("BOOTSTRAP_WAIT_DAG", "true").lower() in ("1", "true", "yes"):
            trigger_dag_and_wait()
        else:
            auth = (AIRFLOW_USER, AIRFLOW_PASSWORD)
            wait_for("DAG visible", lambda: requests.get(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}", auth=auth, timeout=10).status_code == 200)
            requests.post(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns", json={"conf": {"triggered_by": "bootstrap"}}, auth=auth, timeout=30)
            log("DAG declenche (sans attente)")

    log("=== Bootstrap termine avec succes ===")
    log("Interfaces : Airflow http://localhost:8080 | Superset http://localhost:8088 | "
        "Grafana http://localhost:3000 | MLflow http://localhost:5000 | MinIO console http://localhost:9001")


if __name__ == "__main__":
    main()
