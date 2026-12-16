#!/usr/bin/env python3
"""Controle qualite Great Expectations (SparkDF) a l'entree de Silver et en Gold.

Chaque suite declaree dans `expectations/suites.yml` est executee sur la table
Delta correspondante. Les resultats sont :
  - persistes dans serving.quality_results (dashboard Grafana / Superset)
  - ecrits dans docs/quality/quality_report.json
Le job sort en code 1 si une suite critique echoue (tache Airflow en erreur).
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from datetime import datetime

import great_expectations as gx
from great_expectations.core import ExpectationConfiguration
from great_expectations.core.batch import RuntimeBatchRequest
import yaml

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

SUITES_FILE = os.path.join(os.path.dirname(__file__), "expectations", "suites.yml")
REPORT_FILE = os.path.join(S.PROJECT_ROOT, "docs", "quality", "quality_report.json")
DS_NAME = "voltpredict_spark_ds"


def _jsonable(v):
    try:
        json.dumps(v)
        return v
    except TypeError:
        return str(v)


def _short(v, n=240):
    s = str(_jsonable(v))
    return s if len(s) <= n else s[: n - 3] + "..."


def run_suite(context, suite: dict, df, layer_dir: str, layer_key: str, target_name: str):
    ds = context.get_datasource(DS_NAME) if DS_NAME in context.datasources else None
    if ds is None:
        context.add_datasource(
            name=DS_NAME,
            class_name="Datasource",
            module_name="great_expectations.datasource",
            execution_engine={
                "class_name": "SparkDFExecutionEngine",
                "module_name": "great_expectations.execution_engine",
            },
            data_connectors={
                "runtime_connector": {
                    "class_name": "RuntimeDataConnector",
                    "batch_identifiers": ["default_identifier_name"],
                }
            },
        )
    batch_request = RuntimeBatchRequest(
        datasource_name=DS_NAME,
        data_connector_name="runtime_connector",
        data_asset_name=suite["suite_name"],
        runtime_parameters={"batch_data": df},
        batch_identifiers={"default_identifier_name": "voltpredict"},
    )
    validator = context.get_validator(
        batch_request=batch_request,
        create_expectation_suite_with_name=suite["suite_name"],
    )
    for exp in suite.get("expectations", []):
        validator.expectation_suite.add_expectation(
            ExpectationConfiguration(expectation_type=exp["type"], kwargs=exp.get("kwargs", {}))
        )
    result = validator.validate()
    rows = []
    for r in result.results:
        ec = r.expectation_config
        rows.append({
            "type": ec.expectation_type,
            "kwargs": {k: _short(v, 120) for k, v in (ec.kwargs or {}).items()},
            "success": bool(r.success),
            "observed_value": _short((r.result or {}).get("observed_value")),
            "exception": _short(r.exception_info.get("exception_message")) if getattr(r, "exception_info", None) else None,
        })
    succeeded = sum(1 for r in rows if r["success"])
    failed = len(rows) - succeeded
    return {
        "suite_name": suite["suite_name"],
        "layer": suite.get("layer", "?"),
        "table_name": target_name,
        "expectations": len(rows),
        "succeeded": succeeded,
        "failed": failed,
        "success_rate": round(succeeded / len(rows), 4) if rows else 1.0,
        "success": failed == 0,
        "details": {
            "description": suite.get("description", ""),
            "critical": bool(suite.get("critical", True)),
            "failed_expectations": [r for r in rows if not r["success"]],
            "results": rows,
        },
    }


def main():
    t0 = time.time()
    with open(SUITES_FILE, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    suites = cfg["suites"]
    # Filtrage optionnel par couche (ex: GX_LAYERS=silver pour la tache gx_silver du DAG)
    layers_filter = [x.strip() for x in os.getenv("GX_LAYERS", "").split(",") if x.strip()]
    if layers_filter:
        suites = [s for s in suites if s.get("layer") in layers_filter]

    spark = SP.get_spark("voltpredict-gx-quality")
    conn = db.get_conn()

    # Contexte GX ephemere dans un repertoire temporaire en ecriture
    workdir = tempfile.mkdtemp(prefix="gx_voltpredict_")
    os.chdir(workdir)
    context = gx.get_context()

    run_ts = datetime.now()
    report = {"run_ts": run_ts.isoformat(timespec="seconds"), "engine": "great_expectations 0.18.22 / SparkDF",
              "suites": []}
    critical_failures = []

    for suite in suites:
        layer_dir = suite["layer_dir"]
        layer_key = suite["key"]
        target_name = layer_key
        # Resolution du chemin Delta via les helpers de config
        if layer_dir == "bronze":
            path = S.bronze(layer_key)
        elif layer_dir == "silver":
            path = S.silver(layer_key)
        else:
            path = S.gold(layer_key)

        critical = bool(suite.get("critical", True))
        if not SP.table_exists(spark, path):
            entry = {"suite_name": suite["suite_name"], "layer": suite.get("layer"), "table_name": target_name,
                     "expectations": 0, "succeeded": 0, "failed": 0, "success_rate": 1.0, "success": False,
                     "details": {"description": suite.get("description", ""), "critical": critical,
                                 "skipped": True, "reason": "table absente", "failed_expectations": [], "results": []}}
            if not critical:
                entry["success"] = True
            report["suites"].append({"suite_name": entry["suite_name"], "table": f"{layer_dir}.{target_name}",
                                     "success": entry["success"], "expectations": 0, "failed": 0,
                                     "skipped": True, "reason": "table absente"})
            if critical:
                critical_failures.append(f"{suite['suite_name']} (table absente)")
            continue

        df = SP.read_delta(spark, path)
        if suite.get("allow_empty"):
            # RDD non vide ? (les tables temps reel peuvent etre vides au 1er run)
            non_empty = df.limit(1).count() > 0
            if not non_empty:
                entry = {"suite_name": suite["suite_name"], "layer": suite.get("layer"), "table_name": target_name,
                         "expectations": 0, "succeeded": 0, "failed": 0, "success_rate": 1.0, "success": True,
                         "details": {"description": suite.get("description", ""), "critical": critical,
                                     "skipped": True, "reason": "table vide (flux temps reel pas encore recu)",
                                     "failed_expectations": [], "results": []}}
                with conn.cursor() as cur:
                    cur.execute("""INSERT INTO serving.quality_results
                        (run_ts, layer, table_name, suite_name, expectations, succeeded, failed, success_rate, success, details)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (run_ts, entry["layer"], entry["table_name"], entry["suite_name"], 0, 0, 0, 1.0, True,
                         db.Json(entry["details"])))
                report["suites"].append({"suite_name": entry["suite_name"], "table": f"{layer_dir}.{target_name}",
                                         "success": True, "expectations": 0, "failed": 0, "skipped": True,
                                         "reason": entry["details"]["reason"]})
                print(f"[gx] {suite['suite_name']}: SKIP (table vide)")
                continue

        entry = run_suite(context, suite, df, layer_dir, layer_key, target_name)
        entry["details"]["critical"] = critical
        entry["details"]["rows"] = df.count()

        with conn.cursor() as cur:
            cur.execute("""INSERT INTO serving.quality_results
                (run_ts, layer, table_name, suite_name, expectations, succeeded, failed, success_rate, success, details)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (run_ts, entry["layer"], entry["table_name"], entry["suite_name"], entry["expectations"],
                 entry["succeeded"], entry["failed"], entry["success_rate"], entry["success"],
                 db.Json(entry["details"])))

        report["suites"].append({
            "suite_name": entry["suite_name"], "table": f"{layer_dir}.{target_name}",
            "success": entry["success"], "expectations": entry["expectations"],
            "succeeded": entry["succeeded"], "failed": entry["failed"],
            "success_rate": entry["success_rate"],
            "failed_expectations": entry["details"]["failed_expectations"],
        })
        status = "OK" if entry["success"] else "ECHEC"
        print(f"[gx] {suite['suite_name']}: {status} ({entry['succeeded']}/{entry['expectations']} attendus reussis)")
        for fe in entry["details"]["failed_expectations"]:
            print(f"     - {fe['type']} {fe['kwargs']} -> observe={fe['observed_value']} exc={fe['exception']}")
        if not entry["success"] and critical:
            critical_failures.append(suite["suite_name"])

    total_exp = sum(r.get("expectations", 0) for r in report["suites"])
    total_failed = sum(r.get("failed", 0) for r in report["suites"])
    report["summary"] = {"suites": len(report["suites"]),
                         "suites_failed": sum(1 for r in report["suites"] if not r["success"]),
                         "expectations": total_exp, "expectations_failed": total_failed,
                         "critical_failures": critical_failures,
                         "success_rate": round((total_exp - total_failed) / total_exp, 4) if total_exp else 1.0,
                         "duration_seconds": round(time.time() - t0, 1)}
    os.makedirs(os.path.dirname(REPORT_FILE), exist_ok=True)
    with open(REPORT_FILE, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)

    db.log_health(conn, "gx_quality", "quality", "all_suites", rows_in=len(suites),
                  rows_out=len(suites) - len(critical_failures), status="OK" if not critical_failures else "ERROR",
                  latency_ms=int((time.time() - t0) * 1000),
                  details={"expectations": total_exp, "failed": total_failed,
                           "critical_failures": critical_failures})
    print(f"[gx] {len(suites)} suites, {total_exp} attentes, {total_failed} echecs, "
          f"suites critiques en echec: {critical_failures or 'aucune'}")
    conn.close()
    spark.stop()
    if critical_failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
