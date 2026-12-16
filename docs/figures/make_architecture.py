#!/usr/bin/env python3
"""Genere les figures d'architecture et de flux du rapport VoltPredict.

Usage : python docs/figures/make_architecture.py
Sorties : docs/figures/architecture.png, docs/figures/flux_lambda.png
"""
from __future__ import annotations

import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.patches as mpatches  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT_DIR = os.path.dirname(os.path.abspath(__file__))

C_SOURCE = "#e8f1fb"
C_INGEST = "#dbeafe"
C_LAKE = "#e5f5e0"
C_PROC = "#fef3c7"
C_SERV = "#fde2e4"
C_VIZ = "#ede9fe"
C_GOV = "#f1f5f9"
C_PII = "#fee2e2"
EDGE = "#334155"


def box(ax, x, y, w, h, title, lines=(), color=C_LAKE, fontsize=7.5, title_size=8.6,
        pad_top=0.014, line_gap=0.0205):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0.003,rounding_size=0.010",
        linewidth=1.1, edgecolor=EDGE, facecolor=color, zorder=2,
    ))
    ax.text(x + w / 2, y + h - pad_top, title, ha="center", va="top",
            fontsize=title_size, fontweight="bold", color="#0f172a", zorder=3)
    for index, line in enumerate(lines):
        ax.text(x + w / 2, y + h - pad_top - 0.026 - index * line_gap, line,
                ha="center", va="top", fontsize=fontsize, color="#1f2937", zorder=3)


def arrow(ax, start, end, label="", rad=0.0, lw=1.2, dashed=False, fontsize=7.4,
          lpos=None, ha="center", color=EDGE):
    ax.add_patch(FancyArrowPatch(
        start, end, arrowstyle="-|>", mutation_scale=10, linewidth=lw, color=color,
        connectionstyle=f"arc3,rad={rad}", zorder=1, shrinkA=1, shrinkB=1,
        linestyle="--" if dashed else "-",
    ))
    if label:
        mx, my = lpos if lpos else ((start[0] + end[0]) / 2, (start[1] + end[1]) / 2)
        ax.text(mx, my, label, ha=ha, va="center", fontsize=fontsize, color="#334155",
                zorder=4, bbox=dict(boxstyle="round,pad=0.12", fc="white", ec="none", alpha=0.95))


def line(ax, start, end, lw=1.0, color=EDGE):
    ax.plot([start[0], end[0]], [start[1], end[1]], color=color, lw=lw, zorder=1,
            solid_capstyle="round")


def draw_column(ax, x, w, items, y_top, gap):
    """Place une pile de boites, renvoie la liste des ordonnees des centres."""
    centers = []
    y = y_top
    for title, lines, color, height in items:
        box(ax, x, y - height, w, height, title, lines, color)
        centers.append(y - height / 2)
        y -= height + gap
    return centers


def bus(ax, x_left, x_right, centers_left, centers_right, label):
    """Connecte deux colonnes par un bus vertical (fan-in / fan-out)."""
    bus_x = (x_left + x_right) / 2
    low = min(centers_left + centers_right)
    high = max(centers_left + centers_right)
    line(ax, (bus_x, low), (bus_x, high), lw=1.0)
    for cy in centers_left:
        line(ax, (x_left, cy), (bus_x, cy), lw=0.9)
    for cy in centers_right:
        arrow(ax, (bus_x, cy), (x_right, cy), lw=1.1)
    if label:
        ax.text(bus_x, (low + high) / 2, label, rotation=90, ha="center", va="center",
                fontsize=6.6, color="#475569", zorder=4,
                bbox=dict(boxstyle="round,pad=0.10", fc="white", ec="none", alpha=0.95))


def architecture():
    fig, ax = plt.subplots(figsize=(16.6, 9.6))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    ax.text(0.5, 1.045, "VoltPredict — architecture Lambda : couches, composants et flux",
            ha="center", va="top", fontsize=15, fontweight="bold", color="#0f172a")

    w = 0.122
    xs = [0.070, 0.226, 0.382, 0.538, 0.694, 0.850]
    headers = ["SOURCES", "INGESTION", "LAKEHOUSE DELTA", "TRAITEMENT", "SERVING", "RESTITUTION"]
    for x, header in zip(xs, headers):
        ax.text(x, 0.962, header, ha="center", va="center", fontsize=8.6,
                fontweight="bold", color="#475569")

    top = 0.870

    col1 = [
        ("Exports CSV", ["18 mois d'historique", "673 626 sessions", "100 stations"], C_SOURCE, 0.108),
        ("Terrain OCPP", ["simulateur de bornes", "statut toutes les 15 min", "début / fin"], C_SOURCE, 0.108),
        ("PostgreSQL ops", ["référentiels · tarifs", "WAL logique pgoutput", "maintenance_orders"], C_SOURCE, 0.108),
        ("Abonnés (PII)", ["25 000 comptes", "jamais ingéré", "→ subscriber_key"], C_PII, 0.108),
    ]
    col2 = [
        ("Spark batch", ["ingest_to_bronze.py", "zéro transformation", "_batch_id · _source"], C_INGEST, 0.132),
        ("Kafka 3.8 (KRaft)", ["ev.charger_status", "ev.session_events", "5 topics · 3 parts"], C_INGEST, 0.132),
        ("Debezium 2.5", ["CDC pgoutput", "SMT unwrap → __op", "ops.public.*"], C_INGEST, 0.132),
    ]
    col3 = [
        ("BRONZE", ["events_raw · cdc_raw", "6 exports CSV bruts", "append + métadonnées"], C_LAKE, 0.145),
        ("SILVER", ["sessions_history", "dim_* · maintenance", "events dédupliqués", "quarantine_*"], C_LAKE, 0.155),
        ("GOLD", ["fact_sessions · cube_usage", "kpi_station_daily", "ml_availability_dataset", "predictions_latest"], C_LAKE, 0.155),
    ]
    col4 = [
        ("Spark SQL", ["cube GROUPING SETS", "KPI station / heure"], C_PROC, 0.108),
        ("Spark MLlib", ["LogReg + GBT", "cible : dispo à t+30"], C_PROC, 0.108),
        ("MLflow 2.14", ["tracking · artefacts S3", "alias champion"], C_PROC, 0.108),
        ("Réconciliation λ", ["batch vs speed 3 h", "OK / WARN / ALERT"], C_PROC, 0.108),
    ]
    col5 = [
        ("PostgreSQL serving", ["cube_usage · kpi_*", "predictions_latest", "reconciliation",
                                "quality_results · realtime_*"], C_SERV, 0.205),
        ("governance + rôles", ["catalogue · RGPD · lineage", "rétention · matrice d'accès",
                                "superset_ro / grafana_ro"], C_SERV, 0.190),
    ]
    col6 = [
        ("Superset 3.1", ["2 dashboards métier", "19 graphiques"], C_VIZ, 0.125),
        ("Grafana 11", ["temps réel · 30 s", "2 dashboards"], C_VIZ, 0.125),
        ("Utilisateurs", ["exploitation · data · DPO", "aide à la décision"], C_GOV, 0.125),
    ]

    centers1 = draw_column(ax, xs[0], w, col1, top, 0.030)
    centers2 = draw_column(ax, xs[1], w, col2, top, 0.048)
    centers3 = draw_column(ax, xs[2], w, col3, top, 0.036)
    centers4 = draw_column(ax, xs[3], w, col4, top, 0.030)
    centers5 = draw_column(ax, xs[4], w, col5, top, 0.060)
    centers6 = draw_column(ax, xs[5], w, col6, top, 0.055)

    bus(ax, xs[0] + w / 2, xs[1] - w / 2, centers1, centers2, "")
    bus(ax, xs[1] + w / 2, xs[2] - w / 2, centers2, centers3, "")
    bus(ax, xs[2] + w / 2, xs[3] - w / 2, centers3, centers4, "")
    bus(ax, xs[3] + w / 2, xs[4] - w / 2, centers4, centers5, "")
    bus(ax, xs[4] + w / 2, xs[5] - w / 2, centers5, centers6, "")

    box(ax, 0.020, 0.900, 0.960, 0.044,
        "Great Expectations 0.18 — 14 suites : contrôle à l'entrée de Silver puis sur les tables Gold "
        "(une suite critique en échec fait échouer la tâche Airflow)", [], "#bbf7d0", 8.0, 8.8,
        pad_top=0.012)
    box(ax, 0.020, 0.245, 0.960, 0.070,
        "Airflow 2.9 (LocalExecutor) — DAG quotidien à 02:00 Europe/Paris : 11 tâches chaînées, "
        "retries, reprise idempotente par _batch_id ; watchdog streaming toutes les 5 minutes",
        ["Orchestre le chemin batch, déclenche l'entraînement et le scoring, publie le catalogue"],
        C_GOV, 8.0, 8.8, pad_top=0.012)
    arrow(ax, (0.500, 0.315), (0.500, 0.340), dashed=True, lw=1.0)
    arrow(ax, (0.382, 0.898), (0.382, 0.874), dashed=True, lw=1.0)
    ax.set_ylim(0.14, 1.06)

    legend_items = [
        mpatches.Patch(facecolor=C_SOURCE, edgecolor=EDGE, label="Sources"),
        mpatches.Patch(facecolor=C_LAKE, edgecolor=EDGE, label="Lakehouse Delta (MinIO)"),
        mpatches.Patch(facecolor=C_PROC, edgecolor=EDGE, label="Traitement Spark / ML"),
        mpatches.Patch(facecolor=C_SERV, edgecolor=EDGE, label="Serving / gouvernance"),
        mpatches.Patch(facecolor=C_VIZ, edgecolor=EDGE, label="Restitution"),
    ]
    ax.legend(handles=legend_items, loc="lower center", ncol=5, frameon=False,
              fontsize=8.2, bbox_to_anchor=(0.5, 0.005))

    path = os.path.join(OUT_DIR, "architecture.png")
    fig.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return path


def flux_lambda():
    fig, ax = plt.subplots(figsize=(15.0, 7.2))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    ax.text(0.5, 0.97, "Chemin batch, chemin speed et point de réconciliation (architecture Lambda)",
            ha="center", va="top", fontsize=14, fontweight="bold", color="#0f172a")

    ax.add_patch(FancyBboxPatch((0.03, 0.60), 0.94, 0.26,
                                boxstyle="round,pad=0.004,rounding_size=0.012",
                                facecolor=C_PROC, alpha=0.45, edgecolor="#cbd5e1"))
    ax.text(0.045, 0.845, "CHEMIN BATCH — DAG Airflow quotidien (02:00 Europe/Paris)",
            fontsize=10, fontweight="bold", color="#78350f")

    ax.add_patch(FancyBboxPatch((0.03, 0.14), 0.94, 0.26,
                                boxstyle="round,pad=0.004,rounding_size=0.012",
                                facecolor=C_INGEST, alpha=0.45, edgecolor="#cbd5e1"))
    ax.text(0.045, 0.385, "CHEMIN SPEED — Spark Structured Streaming continu",
            fontsize=10, fontweight="bold", color="#1e3a8a")

    batch_steps = ["CSV 18 mois", "Bronze", "Silver", "Gold", "ML + cube", "serving"]
    speed_steps = ["Kafka / CDC", "Bronze", "Silver", "Gold", "agrégat minute", "serving"]
    batch_notes = ["673 k sessions", "append", "nettoyage", "modèle en étoile", "MLlib / SQL", "export"]
    speed_notes = ["ev.* + ops.*", "events_raw", "déduplication", "realtime_kpi", "20 s", "upsert"]

    for index, name in enumerate(batch_steps):
        x = 0.055 + index * 0.157
        box(ax, x, 0.665, 0.135, 0.105, name, [batch_notes[index]], C_PROC, 8, 9, pad_top=0.016)
        if index < len(batch_steps) - 1:
            arrow(ax, (x + 0.135, 0.717), (x + 0.157, 0.717), lw=1.2)

    for index, name in enumerate(speed_steps):
        x = 0.055 + index * 0.157
        box(ax, x, 0.205, 0.135, 0.105, name, [speed_notes[index]], C_INGEST, 8, 9, pad_top=0.016)
        if index < len(speed_steps) - 1:
            arrow(ax, (x + 0.135, 0.257), (x + 0.157, 0.257), lw=1.2)

    box(ax, 0.320, 0.445, 0.360, 0.098, "Réconciliation Lambda (3 dernières heures)",
        ["sessions et énergie : batch vs speed", "écart % · statut OK / WARN / ALERT"], "#bbf7d0", 8.5, 9.5)
    arrow(ax, (0.720, 0.665), (0.640, 0.545), "", rad=0.10, lw=1.3)
    arrow(ax, (0.720, 0.310), (0.640, 0.445), "", rad=-0.10, lw=1.3)
    arrow(ax, (0.500, 0.445), (0.500, 0.400), "", lw=1.3)
    ax.text(0.520, 0.422, "serving.reconciliation", fontsize=8, color="#334155", ha="left",
            bbox=dict(boxstyle="round,pad=0.14", fc="white", ec="none", alpha=0.9))

    ax.text(0.5, 0.075,
            "Le batch garantit la reproductibilité et l'historique ; le speed garantit la fraîcheur ;\n"
            "la réconciliation compare les deux chemins et publie un statut de confiance.",
            ha="center", va="center", fontsize=9, color="#334155")

    path = os.path.join(OUT_DIR, "flux_lambda.png")
    fig.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return path


if __name__ == "__main__":
    os.makedirs(OUT_DIR, exist_ok=True)
    print(architecture())
    print(flux_lambda())
