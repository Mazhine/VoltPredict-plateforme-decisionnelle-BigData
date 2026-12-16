#!/usr/bin/env python3
"""Catalogue de metadonnees, lineage, retention, matrice d'acces et registre RGPD.

Source declarative : governance/catalog.yml + governance/rgpd.yml
Cibles :
  - PostgreSQL : governance.catalog_tables, catalog_columns, lineage_edges,
    retention_policy, access_matrix, rgpd_register
  - Markdown : docs/CATALOG.md (documentation navigable du lakehouse)

Les metadonnees physiques (nombre de lignes, taille, derniere modification,
types de colonnes) sont lues depuis Delta (DESCRIBE DETAIL) et PostgreSQL
(information_schema / pg_total_relation_size).
"""
from __future__ import annotations

import os
import sys
from datetime import datetime

import yaml
from psycopg2.extras import Json

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import db, spark as SP  # noqa: E402

GOV_DIR = os.path.join(S.PROJECT_ROOT, "governance")
CATALOG_MD = os.path.join(S.PROJECT_ROOT, "docs", "CATALOG.md")

# Regles de classification PII appliquees a toutes les colonnes du catalogue
PII_RULES = {
    "subscriber_key": (True, True,
                       "Donnee personnelle pseudonymisee : cle sub_xxxx non reversible sans ops.subscribers - acces analytics uniquement, re-identification interdite"),
    "full_name": (True, False, "PII directe (identite) - ne doit jamais entrer dans le lakehouse ; acces restreint ops"),
    "email": (True, False, "PII directe (coordonnee) - ne doit jamais entrer dans le lakehouse ; acces restreint ops"),
    "plate_number": (True, False, "PII directe (immatriculation) - ne doit jamais entrer dans le lakehouse ; acces restreint ops"),
}


def _fmt_size(mb) -> str:
    if mb is None:
        return "n/a"
    if mb < 1:
        return f"{mb * 1024:.0f} Ko"
    if mb > 1024:
        return f"{mb / 1024:.2f} Go"
    return f"{mb:.1f} Mo"


def delta_stats(spark, rel_path: str):
    full = S.lake_path(rel_path)
    if not SP.table_exists(spark, full):
        return None
    df = SP.read_delta(spark, full)
    cols = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    rows = df.count()
    size_mb = None
    last_updated = None
    try:
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{full}`").first()
        size_mb = round(float(detail["sizeInBytes"] or 0) / (1024 * 1024), 3)
        last_updated = detail["lastModificationTime"]
        rows = int(detail["numRecords"] or rows)
    except Exception as exc:  # noqa: BLE001
        print(f"[catalog] warning DESCRIBE DETAIL {rel_path}: {exc}")
    return {"rows": rows, "size_mb": size_mb, "last_updated": last_updated, "columns": cols}


def pg_stats(conn, pg_table: str):
    schema, table = pg_table.split(".")
    with conn.cursor() as cur:
        cur.execute("""SELECT column_name, data_type FROM information_schema.columns
                       WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position""", (schema, table))
        cols_raw = cur.fetchall()
        if not cols_raw:
            return None
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
        rows = cur.fetchone()[0]
        cur.execute("SELECT pg_total_relation_size(%s) / 1048576.0", (pg_table,))
        size_mb = round(float(cur.fetchone()[0] or 0), 3)
    return {"rows": int(rows), "size_mb": size_mb, "last_updated": None,
            "columns": [(c, t) for c, t in cols_raw]}


def replace_table(conn, table: str, columns: list[str], rows: list[tuple]):
    cols_sql = ", ".join(columns)
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM governance.{table}")
        if rows:
            from psycopg2.extras import execute_values
            execute_values(cur, f"INSERT INTO governance.{table} ({cols_sql}) VALUES %s", rows, page_size=2000)


def main():
    with open(os.path.join(GOV_DIR, "catalog.yml"), encoding="utf-8") as f:
        catalog = yaml.safe_load(f)
    with open(os.path.join(GOV_DIR, "rgpd.yml"), encoding="utf-8") as f:
        rgpd = yaml.safe_load(f)

    spark = SP.get_spark("voltpredict-catalog")
    conn = db.get_conn()
    now = datetime.now()

    table_rows, column_rows, md_tables = [], [], []
    for t in catalog["tables"]:
        desc_cols = t.get("columns") or {}
        if t["storage"] == "delta":
            stats = delta_stats(spark, t["path"])
        else:
            stats = pg_stats(conn, t["pg_table"])
        pii_cols = []
        cols_detail = []
        if stats:
            for cname, ctype in stats["columns"]:
                is_pii, is_pseudo, policy = PII_RULES.get(cname, (False, False, "Aucune donnee personnelle identifiante"))
                if is_pii:
                    pii_cols.append(cname)
                column_rows.append((t["name"], cname, ctype, desc_cols.get(cname, ""), is_pii, is_pseudo, policy))
                cols_detail.append((cname, ctype, desc_cols.get(cname, ""), is_pii, is_pseudo))
        table_rows.append((
            t["name"], t["layer"], "Delta Lake" if t["storage"] == "delta" else "PostgreSQL",
            t.get("owner"), t.get("description"), t.get("classification"), t.get("retention"),
            stats["rows"] if stats else None, stats["size_mb"] if stats else None,
            stats["last_updated"] if stats else None, ", ".join(pii_cols), now,
        ))
        md_tables.append({"meta": t, "stats": stats, "cols": cols_detail, "pii": pii_cols,
                          "storage": "Delta Lake" if t["storage"] == "delta" else "PostgreSQL"})

    replace_table(conn, "catalog_tables",
                  ["table_name", "layer", "format", "owner", "description", "classification", "retention",
                   "row_count", "size_mb", "last_updated", "pii_columns", "updated_at"], table_rows)
    replace_table(conn, "catalog_columns",
                  ["table_name", "column_name", "data_type", "description", "is_pii", "is_pseudonymized", "policy"],
                  column_rows)

    lineage_rows = [(a, b, p, a.split(".")[0] if "." in a else "source", b.split(".")[0] if "." in b else "target", now)
                    for a, b, p in rgpd.get("lineage", [])]
    replace_table(conn, "lineage_edges", ["source", "target", "process", "layer_from", "layer_to", "updated_at"],
                  lineage_rows)

    retention_rows = [(r["dataset"], r["category"], r["retention_period"], r["legal_basis"], r["action"], now)
                      for r in rgpd.get("retention", [])]
    replace_table(conn, "retention_policy", ["dataset", "category", "retention_period", "legal_basis", "action", "updated_at"],
                  retention_rows)

    access_rows = [(a["role_name"], a["dataset"], a["access_level"], a["justification"]) for a in rgpd.get("access_matrix", [])]
    replace_table(conn, "access_matrix", ["role_name", "dataset", "access_level", "justification"], access_rows)

    register_rows = [(g["id"], g["processing"], g["purpose"], g["data_categories"], g["data_subjects"], g["legal_basis"],
                      g["recipients"], g["retention"], g["measures"], now) for g in rgpd.get("rgpd_register", [])]
    replace_table(conn, "rgpd_register", ["id", "processing", "purpose", "data_categories", "data_subjects",
                                          "legal_basis", "recipients", "retention", "measures", "updated_at"], register_rows)

    # --------------------------- Generation du Markdown ---------------------
    lines = []
    lines.append("# Catalogue de donnees VoltPredict\n")
    lines.append(f"> Genere automatiquement par `jobs/governance/build_catalog.py` le {now.strftime('%d/%m/%Y %H:%M')} "
                 f"(source : `governance/catalog.yml`, `governance/rgpd.yml`).\n")
    lines.append("Le catalogue est egalement disponible en SQL dans le schema PostgreSQL `governance` "
                 "(`catalog_tables`, `catalog_columns`, `lineage_edges`, `retention_policy`, `access_matrix`, `rgpd_register`).\n")
    layers = [("bronze", "Bronze (donnees brutes)"), ("silver", "Silver (donnees nettoyees et conformes)"),
              ("gold", "Gold (donnees metier, ML et temps reel)"),
              ("serving", "Serving (PostgreSQL, expose BI/monitoring)"),
              ("governance", "Gouvernance (PostgreSQL, metadonnees)")]
    lines.append("## Vue d'ensemble\n")
    lines.append("| Couche | Table | Format | Lignes | Taille | Derniere mise a jour | Classification |")
    lines.append("|---|---|---|---:|---:|---|---|")
    for item in md_tables:
        t, st = item["meta"], item["stats"]
        lu = st["last_updated"].strftime("%d/%m/%Y %H:%M") if st and st["last_updated"] else "n/a"
        nb_rows = f"{st['rows']:,}".replace(",", " ") if st else "n/a"
        lines.append(f"| {t['layer']} | `{t['name']}` | {item['storage']} | "
                     f"{nb_rows} | {_fmt_size(st['size_mb']) if st else 'n/a'} | {lu} | {t.get('classification', '')} |")
    lines.append("")
    for layer, title in layers:
        subset = [i for i in md_tables if i["meta"]["layer"] == layer]
        if not subset:
            continue
        lines.append(f"## {title}\n")
        for item in subset:
            t, st = item["meta"], item["stats"]
            lines.append(f"### `{t['name']}`\n")
            lines.append(f"- **Description** : {t.get('description', '')}")
            lines.append(f"- **Proprietaire** : {t.get('owner', '')}")
            lines.append(f"- **Stockage** : {item['storage']}"
                         + (f" (`{t.get('pg_table')}`)" if t["storage"] == "postgres" else f" (`{S.lake_path(t['path'])}`)"))
            lines.append(f"- **Volume** : {st['rows'] if st else 'n/a'} lignes, {_fmt_size(st['size_mb']) if st else 'n/a'}")
            lines.append(f"- **Classification** : {t.get('classification', '')}")
            lines.append(f"- **Retention** : {t.get('retention', '')}")
            if item["pii"]:
                lines.append(f"- **Colonnes personnelles** : {', '.join('`' + c + '`' for c in item['pii'])}")
            lines.append("")
            if item["cols"]:
                lines.append("| Colonne | Type | Description | PII | Pseudonymisee |")
                lines.append("|---|---|---|---|---|")
                for cname, ctype, cdesc, is_pii, is_pseudo in item["cols"]:
                    lines.append(f"| `{cname}` | {ctype} | {cdesc} | {'Oui' if is_pii else 'Non'} | {'Oui' if is_pseudo else 'Non'} |")
                lines.append("")
    lines.append("## Lineage (graphe de dependances)\n")
    lines.append("| Source | Cible | Processus |")
    lines.append("|---|---|---|")
    for a, b, p in rgpd.get("lineage", []):
        lines.append(f"| `{a}` | `{b}` | `{p}` |")
    lines.append("")
    lines.append("## Politique de retention\n")
    lines.append("| Jeu de donnees | Categorie | Duree | Base legale | Action |")
    lines.append("|---|---|---|---|---|")
    for r in rgpd.get("retention", []):
        lines.append(f"| `{r['dataset']}` | {r['category']} | {r['retention_period']} | {r['legal_basis']} | {r['action']} |")
    lines.append("")
    lines.append("## Matrice des acces\n")
    lines.append("| Role | Jeu de donnees | Acces | Justification |")
    lines.append("|---|---|---|---|")
    for a in rgpd.get("access_matrix", []):
        lines.append(f"| {a['role_name']} | {a['dataset']} | {a['access_level']} | {a['justification']} |")
    lines.append("")
    lines.append("## Registre des traitements (extrait RGPD)\n")
    lines.append("| ID | Traitement | Finalite | Base legale | Retention |")
    lines.append("|---|---|---|---|---|")
    for g in rgpd.get("rgpd_register", []):
        lines.append(f"| {g['id']} | {g['processing']} | {g['purpose']} | {g['legal_basis']} | {g['retention']} |")
    lines.append("")
    os.makedirs(os.path.dirname(CATALOG_MD), exist_ok=True)
    with open(CATALOG_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    pres = sum(1 for r in table_rows if r[7] is not None)
    db.log_health(conn, "build_catalog", "governance", "catalog_tables", rows_in=len(table_rows), rows_out=len(table_rows),
                  status="OK", details={"tables_presentes": pres, "colonnes": len(column_rows),
                                        "lineage_edges": len(lineage_rows), "rgpd": len(register_rows)})
    print(f"[catalog] {len(table_rows)} tables ({pres} physiques), {len(column_rows)} colonnes, "
          f"{len(lineage_rows)} aretes de lineage, {len(register_rows)} traitements RGPD -> docs/CATALOG.md")
    conn.close()
    spark.stop()


if __name__ == "__main__":
    main()
