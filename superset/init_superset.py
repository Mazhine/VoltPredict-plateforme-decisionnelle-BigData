"""Provisionnement idempotent de Superset pour VoltPredict.

Cree (ou met a jour) :
  - la connexion a la base "serving" (utilisateur lecture seule superset_ro) ;
  - les datasets physiques (cube analytique, KPI, ML, qualite, gouvernance) ;
  - les metriques/metadonnees associees ;
  - les graphiques et deux dashboards metier.

Le script est execute apres `superset db upgrade` et `superset init`.
Il est concu pour ne jamais empecher le demarrage du serveur : les erreurs
sont journalisees graphique par graphique.
"""
from __future__ import annotations

import json
import os
import traceback

from superset.app import create_app

DB_NAME = "VoltPredict - Serving (lecture seule)"
DB_URI = os.getenv(
    "SUPERSET_SERVING_URI",
    "postgresql+psycopg2://superset_ro:superset_ro@postgres:5432/serving",
)

# ---------------------------------------------------------------------------
# Datasets : colonnes temporelles, metriques et formats d'affichage
# ---------------------------------------------------------------------------
DATASETS = {
    "cube_usage": {
        "schema": "serving",
        "description": (
            "Cube analytique Spark SQL : sessions, energie et revenu par ville, "
            "station, classe de puissance, tranche horaire et type de jour."
        ),
        "temporal": [],
        "metrics": [
            {"name": "Sessions", "expr": "SUM(sessions)", "format": ",.0f"},
            {"name": "Énergie (kWh)", "expr": "SUM(energy_kwh)", "format": ",.0f"},
            {"name": "Revenu (EUR)", "expr": "SUM(revenue_eur)", "format": ",.0f"},
            {
                "name": "Durée moyenne (min)",
                "expr": "SUM(avg_duration_min * sessions) / NULLIF(SUM(sessions), 0)",
                "format": ",.1f",
            },
        ],
    },
    "kpi_station_daily": {
        "schema": "serving",
        "description": (
            "KPI quotidiens par station : volumes, revenu, minutes occupees, "
            "taux d'utilisation et de disponibilite."
        ),
        "main_dttm_col": "day",
        "temporal": ["day"],
        "metrics": [
            {"name": "Sessions", "expr": "SUM(sessions)", "format": ",.0f"},
            {"name": "Énergie (kWh)", "expr": "SUM(energy_kwh)", "format": ",.0f"},
            {"name": "Revenu (EUR)", "expr": "SUM(revenue_eur)", "format": ",.0f"},
            {"name": "Taux d'utilisation moyen", "expr": "AVG(utilization_rate)", "format": ".1%"},
            {
                "name": "Taux de disponibilité moyen",
                "expr": "AVG(availability_rate)",
                "format": ".1%",
            },
            {"name": "Minutes de panne", "expr": "SUM(fault_minutes)", "format": ",.0f"},
        ],
    },
    "station_hourly_usage": {
        "schema": "serving",
        "description": "Occupation horaire des stations (slots de 30 minutes agregation par heure).",
        "main_dttm_col": "day",
        "temporal": ["day"],
        "metrics": [
            {"name": "Sessions", "expr": "SUM(sessions)", "format": ",.0f"},
            {"name": "Énergie (kWh)", "expr": "SUM(energy_kwh)", "format": ",.0f"},
            {"name": "Revenu (EUR)", "expr": "SUM(revenue_eur)", "format": ",.0f"},
            {"name": "Occupation moyenne", "expr": "AVG(occupancy_rate)", "format": ".1%"},
        ],
    },
    "predictions_latest": {
        "schema": "serving",
        "description": (
            "Dernier scoring ML par borne : probabilite d'etre disponible a t+30 min, "
            "classe predite et niveau de risque."
        ),
        "main_dttm_col": "scored_at",
        "temporal": ["scored_at", "target_ts"],
        "metrics": [
            {"name": "Bornes", "expr": "COUNT(*)", "format": ",.0f"},
            {
                "name": "Probabilité moyenne de disponibilité",
                "expr": "AVG(prob_available)",
                "format": ".1%",
            },
            {
                "name": "Bornes prédites indisponibles",
                "expr": "SUM(CASE WHEN predicted_available THEN 0 ELSE 1 END)",
                "format": ",.0f",
            },
        ],
    },
    "reconciliation": {
        "schema": "serving",
        "description": (
            "Reconciliation Lambda par heure : sessions et energie vues par le batch "
            "et par le flux temps reel, ecart et statut."
        ),
        "main_dttm_col": "hour_ts",
        "temporal": ["hour_ts", "computed_at"],
        "metrics": [
            {"name": "Heures", "expr": "COUNT(*)", "format": ",.0f"},
            {
                "name": "Écart moyen sessions (%)",
                "expr": "AVG(sessions_diff_pct)",
                "format": ",.1f",
            },
        ],
    },
    "model_metrics": {
        "schema": "serving",
        "description": "Metriques des modeles entraines (MLflow) : AUC, accuracy, precision/rappel.",
        "main_dttm_col": "trained_at",
        "temporal": ["trained_at"],
        "metrics": [
            {"name": "Runs", "expr": "COUNT(*)", "format": ",.0f"},
            {"name": "AUC ROC moyenne", "expr": "AVG(auc_roc)", "format": ".3f"},
            {"name": "AUC PR moyenne", "expr": "AVG(auc_pr)", "format": ".3f"},
        ],
    },
    "quality_results": {
        "schema": "serving",
        "description": "Resultats des suites Great Expectations (couches Silver et Gold).",
        "main_dttm_col": "run_ts",
        "temporal": ["run_ts"],
        "metrics": [
            {"name": "Contrôles", "expr": "COUNT(*)", "format": ",.0f"},
            {"name": "Taux de réussite moyen", "expr": "AVG(success_rate)", "format": ".1%"},
        ],
    },
    "catalog_tables": {
        "schema": "governance",
        "description": "Catalogue de metadonnees : tables, couches, classification, retention, volumes.",
        "temporal": [],
        "metrics": [
            {"name": "Tables", "expr": "COUNT(*)", "format": ",.0f"},
            {"name": "Lignes", "expr": "SUM(row_count)", "format": ",.0f"},
            {"name": "Taille (Mo)", "expr": "SUM(size_mb)", "format": ",.1f"},
        ],
    },
    "rgpd_register": {
        "schema": "governance",
        "description": "Registre RGPD des traitements : finalites, bases legales, durees de conservation.",
        "temporal": [],
        "metrics": [{"name": "Traitements", "expr": "COUNT(*)", "format": ",.0f"}],
    },
}


def log(message: str) -> None:
    print(f"[superset-init] {message}", flush=True)


# ---------------------------------------------------------------------------
# Helpers de provisioning
# ---------------------------------------------------------------------------
def upsert_database(db, Database):
    database = db.session.query(Database).filter_by(database_name=DB_NAME).first()
    if database is None:
        database = Database(database_name=DB_NAME)
        db.session.add(database)
    database.set_sqlalchemy_uri(DB_URI)
    database.expose_in_sqllab = True
    database.allow_dml = False
    database.allow_run_async = False
    database.allow_csv_upload = False
    database.extra = json.dumps(
        {
            "metadata_params": {},
            "engine_params": {},
            "metadata_cache_timeout": {},
            "schemas_allowed_for_csv_upload": [],
        }
    )
    db.session.commit()
    log(f"connexion '{DB_NAME}' prete ({DB_URI.split('@')[-1]})")
    return database


def upsert_dataset(db, SqlaTable, SqlMetric, database, name, spec):
    dataset = (
        db.session.query(SqlaTable)
        .filter_by(table_name=name, schema=spec.get("schema", "serving"))
        .first()
    )
    created = dataset is None
    if dataset is None:
        dataset = SqlaTable(table_name=name, schema=spec.get("schema", "serving"))
        dataset.database = database
        db.session.add(dataset)
        db.session.flush()

    dataset.database = database
    dataset.description = spec.get("description")
    dataset.main_dttm_col = spec.get("main_dttm_col")
    dataset.filter_select_enabled = True
    dataset.fetch_metadata(commit=False)

    temporal = set(spec.get("temporal") or [])
    for column in dataset.columns:
        if column.column_name in temporal:
            column.is_dttm = True

    existing = {metric.metric_name: metric for metric in dataset.metrics}
    metrics = list(dataset.metrics)
    for metric_spec in spec["metrics"]:
        metric = existing.get(metric_spec["name"])
        if metric is None:
            metric = SqlMetric(
                metric_name=metric_spec["name"],
                expression=metric_spec["expr"],
                metric_type="?",
            )
            metrics.append(metric)
        else:
            metric.expression = metric_spec["expr"]
        if metric_spec.get("format"):
            metric.d3format = metric_spec["format"]
    dataset.metrics = metrics
    db.session.commit()
    log(
        f"dataset {spec.get('schema', 'serving')}.{name} "
        f"({'cree' if created else 'mis a jour'}) : "
        f"{len(dataset.columns)} colonnes, {len(dataset.metrics)} metriques"
    )
    return dataset


# Le cube Spark contient des lignes de rollup non additives entre elles : les
# graphiques qui l'interrogent filtrent city='ALL' (grain power_class x
# time_band x day_type, additif et couvrant tout le reseau).
CUBE_TOTAL_FILTER = [{
    "clause": "WHERE", "comparator": "ALL", "expressionType": "SIMPLE",
    "filterOptionName": "filter_city_all", "isExtra": False, "isNew": False,
    "operator": "==", "sqlExpression": None, "subject": "city",
}]


def upsert_chart(db, Slice, dataset, name, viz_type, description="", **params):
    # Materialise les attributs du dataset AVANT de creer un Slice en attente :
    # sinon l'acces a dataset.id declenche un autoflush du Slice incomplet
    # (datasource_type=None) et l'evenement before_insert de Superset leve KeyError.
    ds_id = dataset.id
    ds_name = dataset.table_name
    ds_dttm = dataset.main_dttm_col
    chart = db.session.query(Slice).filter_by(slice_name=name).first()
    if chart is None:
        chart = Slice(slice_name=name)
        db.session.add(chart)

    form_data = {
        "datasource": f"{ds_id}__table",
        "viz_type": viz_type,
        "time_range": "No filter",
        "adhoc_filters": [],
        "color_scheme": "supersetColors",
        "row_limit": 100,
    }
    if ds_dttm:
        form_data["granularity_sqla"] = ds_dttm
        form_data["time_grain_sqla"] = "P1D"
    form_data.update(params)

    chart.datasource_type = "table"
    chart.datasource_id = ds_id
    chart.datasource_name = ds_name
    chart.viz_type = viz_type
    chart.params = json.dumps(form_data, ensure_ascii=False)
    chart.description = description
    chart.cache_timeout = 60
    db.session.flush()
    return chart


def build_position(rows, header_text):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": header_text},
        },
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "children": [],
            "parents": ["ROOT_ID"],
        },
    }
    for row_index, row in enumerate(rows, start=1):
        row_id = f"ROW-{row_index}"
        chart_ids = []
        for chart_index, item in enumerate(row, start=1):
            component_id = f"CHART-{row_index}-{chart_index}"
            chart = item["chart"]
            position[component_id] = {
                "id": component_id,
                "type": "CHART",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": chart.id,
                    "sliceName": chart.slice_name,
                    "uuid": str(chart.uuid),
                    "width": item["width"],
                    "height": item["height"],
                },
            }
            chart_ids.append(component_id)
        position[row_id] = {
            "id": row_id,
            "type": "ROW",
            "children": chart_ids,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        position["GRID_ID"]["children"].append(row_id)
    return position


def upsert_dashboard(db, Dashboard, slug, title, description, rows):
    dashboard = db.session.query(Dashboard).filter_by(slug=slug).first()
    if dashboard is None:
        dashboard = Dashboard(slug=slug)
        db.session.add(dashboard)
    dashboard.dashboard_title = title
    dashboard.description = description
    dashboard.published = True
    dashboard.css = ""
    dashboard.json_metadata = json.dumps(
        {
            "refresh_frequency": 0,
            "color_scheme": "supersetColors",
            "expanded_slices": {},
            "label_colors": {},
        }
    )
    dashboard.position_json = json.dumps(build_position(rows, title), ensure_ascii=False)
    dashboard.slices = [item["chart"] for row in rows for item in row]
    db.session.commit()
    log(f"dashboard '{title}' pret : {sum(len(row) for row in rows)} graphiques")
    return dashboard


# ---------------------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------------------
def main() -> int:
    app = create_app()
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        database = upsert_database(db, Database)

        datasets = {}
        for name, spec in DATASETS.items():
            try:
                datasets[name] = upsert_dataset(
                    db, SqlaTable, SqlMetric, database, name, spec
                )
            except Exception:  # pragma: no cover - diagnostic au demarrage
                db.session.rollback()
                log(f"ERREUR dataset {name} :\n{traceback.format_exc()}")

        # ------------------------------------------------------------------
        # Dashboard 1 : pilotage du reseau
        # ------------------------------------------------------------------
        try:
            cube = datasets["cube_usage"]
            kpi = datasets["kpi_station_daily"]
            hourly = datasets["station_hourly_usage"]
            predictions = datasets["predictions_latest"]

            charts = {}

            charts["sessions_total"] = upsert_chart(
                db, Slice, kpi, "Sessions terminées (18 mois)", "big_number_total",
                "Volume total de sessions de recharge terminees sur l'historique.",
                metric="Sessions", subheader="sessions de recharge", y_axis_format=",.0f",
            )
            charts["energy_total"] = upsert_chart(
                db, Slice, kpi, "Énergie distribuée (kWh)", "big_number_total",
                "Energie totale delivree par le reseau sur l'historique.",
                metric="Énergie (kWh)", subheader="kilowattheures", y_axis_format=",.0f",
            )
            charts["revenue_total"] = upsert_chart(
                db, Slice, kpi, "Revenu estimé (EUR)", "big_number_total",
                "Revenu estime a partir des tarifs et de l'energie delivree.",
                metric="Revenu (EUR)", subheader="euros", y_axis_format=",.0f",
            )
            charts["utilization"] = upsert_chart(
                db, Slice, kpi, "Taux d'utilisation moyen", "big_number_total",
                "Taux d'occupation moyen des bornes (minutes occupees / capacite).",
                metric="Taux d'utilisation moyen", subheader="sur 18 mois",
                y_axis_format=".1%",
            )
            charts["sessions_city"] = upsert_chart(
                db, Slice, kpi, "Sessions par ville", "dist_bar",
                "Comparaison des volumes de sessions entre les villes du reseau.",
                metrics=["Sessions"], groupby=["city"], columns=[],
                order_desc=True, row_limit=20, y_axis_format=",.0f",
                x_axis_label="Ville", y_axis_label="Sessions",
            )
            charts["revenue_band"] = upsert_chart(
                db, Slice, cube, "Revenu par tranche horaire", "dist_bar",
                "Revenu estime selon la tranche horaire (nuit, matin, apres-midi, soir).",
                metrics=["Revenu (EUR)"], groupby=["time_band"], columns=[],
                adhoc_filters=CUBE_TOTAL_FILTER,
                order_desc=True, row_limit=20, y_axis_format=",.0f",
                x_axis_label="Tranche horaire", y_axis_label="Revenu (EUR)",
            )
            charts["energy_power"] = upsert_chart(
                db, Slice, cube, "Énergie par classe de puissance", "pie",
                "Repartition de l'energie delivree entre bornes normales et rapides.",
                metric="Énergie (kWh)", groupby=["power_class"], row_limit=10,
                adhoc_filters=CUBE_TOTAL_FILTER,
                donut=True, show_labels=True, label_type="key_percent",
                sort_by_metric=True, y_axis_format=",.0f",
            )
            charts["sessions_day"] = upsert_chart(
                db, Slice, kpi, "Sessions par jour", "line",
                "Evolution quotidienne des sessions sur les 150 derniers jours.",
                metrics=["Sessions"], groupby=[], show_legend=True,
                rich_tooltip=True, y_axis_format=",.0f",
            )
            charts["availability_day"] = upsert_chart(
                db, Slice, kpi, "Disponibilité moyenne par jour", "line",
                "Taux de disponibilite moyen des bornes, agrege par jour.",
                metrics=["Taux de disponibilité moyen"], groupby=[],
                show_legend=True, rich_tooltip=True, y_axis_format=".1%",
            )
            charts["occupancy_hour"] = upsert_chart(
                db, Slice, hourly, "Heures les plus chargées", "dist_bar",
                "Taux d'occupation moyen par heure de la journee (heures les plus "
                "chargees en premier).",
                metrics=["Occupation moyenne"], groupby=["hour"], columns=[],
                order_desc=True, row_limit=24, y_axis_format=".1%",
                x_axis_label="Heure", y_axis_label="Occupation moyenne",
            )
            charts["occupancy_grid"] = upsert_chart(
                db, Slice, cube, "Occupation par type de jour et tranche horaire",
                "table",
                "Volumes et energie selon le type de jour (semaine/week-end) et la "
                "tranche horaire.",
                query_mode="aggregate", groupby=["day_type", "time_band"],
                metrics=["Sessions", "Énergie (kWh)", "Durée moyenne (min)"],
                adhoc_filters=CUBE_TOTAL_FILTER,
                order_desc=True, row_limit=20,
            )
            charts["top_stations"] = upsert_chart(
                db, Slice, kpi, "Top 10 stations par taux d'utilisation", "table",
                "Stations les plus sollicitees sur la periode, avec volume et revenu.",
                query_mode="aggregate", groupby=["station_name", "city"],
                metrics=["Taux d'utilisation moyen", "Sessions", "Revenu (EUR)"],
                order_desc=True, row_limit=10,
            )
            charts["risk_distribution"] = upsert_chart(
                db, Slice, predictions,
                "Répartition du risque de disponibilité (t+30 min)", "dist_bar",
                "Nombre de bornes par niveau de risque predit par le modele champion.",
                metrics=["Bornes"], groupby=["risk_level"], columns=[],
                order_desc=True, row_limit=10, y_axis_format=",.0f",
                x_axis_label="Niveau de risque", y_axis_label="Bornes",
            )
            charts["risk_chargers"] = upsert_chart(
                db, Slice, predictions, "Bornes les plus à risque", "table",
                "Bornes dont la probabilite d'etre disponibles dans 30 minutes est la "
                "plus faible.",
                query_mode="raw",
                all_columns=[
                    "city", "station_name", "charge_point_id",
                    "prob_available", "risk_level", "target_ts",
                ],
                order_by_cols=[json.dumps(["prob_available", True])],
                row_limit=15,
            )

            main_rows = [
                [
                    {"chart": charts["sessions_total"], "width": 3, "height": 32},
                    {"chart": charts["energy_total"], "width": 3, "height": 32},
                    {"chart": charts["revenue_total"], "width": 3, "height": 32},
                    {"chart": charts["utilization"], "width": 3, "height": 32},
                ],
                [
                    {"chart": charts["sessions_city"], "width": 4, "height": 52},
                    {"chart": charts["revenue_band"], "width": 4, "height": 52},
                    {"chart": charts["energy_power"], "width": 4, "height": 52},
                ],
                [
                    {"chart": charts["sessions_day"], "width": 8, "height": 52},
                    {"chart": charts["availability_day"], "width": 4, "height": 52},
                ],
                [
                    {"chart": charts["occupancy_hour"], "width": 4, "height": 52},
                    {"chart": charts["occupancy_grid"], "width": 8, "height": 52},
                ],
                [
                    {"chart": charts["top_stations"], "width": 7, "height": 60},
                    {"chart": charts["risk_distribution"], "width": 5, "height": 60},
                ],
                [
                    {"chart": charts["risk_chargers"], "width": 12, "height": 60},
                ],
            ]
            upsert_dashboard(
                db, Dashboard, "voltpredict-pilotage",
                "VoltPredict — Pilotage du réseau de recharge",
                "Vue metier du cube analytique et des predictions de disponibilite "
                "des bornes de recharge pour vehicules electriques.",
                main_rows,
            )
        except Exception:  # pragma: no cover - diagnostic au demarrage
            db.session.rollback()
            log(f"ERREUR dashboard pilotage :\n{traceback.format_exc()}")

        # ------------------------------------------------------------------
        # Dashboard 2 : modeles, qualite et gouvernance
        # ------------------------------------------------------------------
        try:
            models = datasets["model_metrics"]
            reconciliation = datasets["reconciliation"]
            quality = datasets["quality_results"]
            catalog = datasets["catalog_tables"]
            rgpd = datasets["rgpd_register"]

            charts2 = {}
            charts2["model_kpi"] = upsert_chart(
                db, Slice, models, "Performance des modeles (MLflow)", "table",
                "Comparaison des modeles entraines : AUC ROC, AUC PR et nombre de runs.",
                query_mode="aggregate", groupby=["model_name", "model_family"],
                metrics=["AUC ROC moyenne", "AUC PR moyenne", "Runs"],
                order_desc=True, row_limit=20,
            )
            charts2["model_runs"] = upsert_chart(
                db, Slice, models, "Derniers runs enregistrés", "table",
                "Detail des runs MLflow avec metriques de classification.",
                query_mode="raw",
                all_columns=[
                    "model_name", "model_family", "auc_roc", "auc_pr", "accuracy",
                    "f1_available", "test_rows", "is_champion", "trained_at",
                ],
                order_by_cols=[json.dumps(["trained_at", False])],
                row_limit=20,
            )
            charts2["reconciliation"] = upsert_chart(
                db, Slice, reconciliation, "Réconciliation Lambda : batch vs speed",
                "table",
                "Comparaison horaire des sessions et de l'energie vues par le batch "
                "et par le flux temps reel.",
                query_mode="raw",
                all_columns=[
                    "hour_ts", "batch_sessions", "stream_sessions",
                    "sessions_diff_pct", "batch_energy_kwh", "stream_energy_kwh",
                    "energy_diff_pct", "status",
                ],
                order_by_cols=[json.dumps(["hour_ts", False])],
                row_limit=50,
            )
            charts2["quality"] = upsert_chart(
                db, Slice, quality, "Contrôles Great Expectations (dernier run)",
                "table",
                "Resultats des suites de qualite a l'entree de Silver et sur les "
                "tables Gold.",
                query_mode="raw",
                all_columns=[
                    "run_ts", "layer", "table_name", "suite_name", "expectations",
                    "succeeded", "failed", "success_rate", "success",
                ],
                order_by_cols=[json.dumps(["run_ts", False])],
                row_limit=25,
            )
            charts2["catalog"] = upsert_chart(
                db, Slice, catalog, "Catalogue de données (gouvernance)", "table",
                "Tables du lakehouse et de la couche serving : couche, format, "
                "classification, retention et volumes.",
                query_mode="raw",
                all_columns=[
                    "table_name", "layer", "format", "classification", "owner",
                    "retention", "row_count", "size_mb",
                ],
                order_by_cols=[json.dumps(["layer", True]), json.dumps(["table_name", True])],
                row_limit=80,
            )
            charts2["rgpd"] = upsert_chart(
                db, Slice, rgpd, "Registre RGPD des traitements", "table",
                "Traitements de donnees personnelles : finalite, base legale, "
                "destinataires et duree de conservation.",
                query_mode="raw",
                all_columns=["id", "processing", "purpose", "legal_basis", "retention"],
                order_by_cols=[json.dumps(["id", True])],
                row_limit=20,
            )

            governance_rows = [
                [
                    {"chart": charts2["model_kpi"], "width": 6, "height": 55},
                    {"chart": charts2["model_runs"], "width": 6, "height": 55},
                ],
                [
                    {"chart": charts2["reconciliation"], "width": 12, "height": 55},
                ],
                [
                    {"chart": charts2["quality"], "width": 12, "height": 70},
                ],
                [
                    {"chart": charts2["catalog"], "width": 7, "height": 70},
                    {"chart": charts2["rgpd"], "width": 5, "height": 70},
                ],
            ]
            upsert_dashboard(
                db, Dashboard, "voltpredict-gouvernance",
                "VoltPredict — Modèles, qualité et gouvernance",
                "Suivi des modeles ML, de la reconciliation Lambda, des controles "
                "qualite et du catalogue de metadonnees / registre RGPD.",
                governance_rows,
            )
        except Exception:  # pragma: no cover - diagnostic au demarrage
            db.session.rollback()
            log(f"ERREUR dashboard gouvernance :\n{traceback.format_exc()}")

    log("provisionnement termine")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
