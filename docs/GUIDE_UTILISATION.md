# VoltPredict — Prédire la disponibilité d'une borne de recharge

**Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef

Plateforme décisionnelle de bout en bout (ingestion, lakehouse médaillon, qualité, ML,
orchestration, restitution, gouvernance) construite autour d'une question métier simple :

> **« Cette borne sera-t-elle disponible pour un conducteur dans 30 minutes ? »**

Projet *Processus Décisionnel BigData* — sujet B (bornes de recharge pour véhicules
électriques). Architecture **Lambda**, exécution 100 % locale via Docker Compose.

---

## 1. Le problème

Un opérateur de 100 stations / 400 bornes de recharge ne sait pas, à un instant donné,
quelles bornes seront libérées dans la demi-heure. Résultat : files d'attente,
conducteurs qui renoncent, énergie et revenu perdus, et aucune visibilité sur les
bornes qui vont tomber en panne aux heures de pointe.

VoltPredict répond à trois besoins :

| Besoin | Réponse apportée |
|---|---|
| Piloter l'activité | Cube analytique Spark SQL (18 mois, 673 k sessions) + KPI quotidiens par station |
| Anticiper la disponibilité | Modèle MLlib léger (`label_available` à t+30 min) exposé borne par borne |
| Garantir la confiance | Great Expectations à l'entrée de Silver, catalogue de métadonnées, registre RGPD, réconciliation Lambda |

## 2. Architecture

Architecture **Lambda** justifiée (voir `docs/ARCHITECTURE.md`) :

```
   CSV 18 mois (90 Mo)                          Terrain (OCPP) + Postgres ops
          │                                              │
          │  batch                                       │  speed
          ▼                                              ▼
   ┌──────────────┐                            ┌──────────────────┐
   │ ingest_to_   │                            │ Kafka 3.8 (KRaft)│
   │ bronze (Spark)│                           │ Debezium (CDC)   │
   └──────┬───────┘                            └────────┬─────────┘
          ▼                                             ▼
   ╔══════════════════════════════════════════════════════════════╗
   ║  LAKEHOUSE DELTA sur MinIO — médaillon Bronze → Silver → Gold ║
   ║  Great Expectations à l'entrée de Silver et sur Gold          ║
   ╚══════════════════════════════┬═══════════════════════════════╝
                                  │
              ┌───────────────────┼────────────────────┐
              ▼                   ▼                    ▼
        Spark SQL cube      Spark MLlib          Réconciliation
        + KPI station       (LogReg / GBT)       batch vs speed
              │                   │                    │
              └───────────────────┴────────────────────┘
                                  ▼
                   PostgreSQL `serving` + `governance`
                                  │
                   ┌──────────────┴──────────────┐
                   ▼                             ▼
            Superset (métier)             Grafana (temps réel)
                                  ▲
                   Airflow (DAG quotidien) + MLflow (tracking & registry)
```

Points clés :

- **Batch** : 18 mois d'historique (540 jours, 673 626 sessions) rejoué chaque nuit par
  le DAG Airflow `voltpredict_daily` (02:00 Europe/Paris).
- **Speed** : simulateur OCPP → Kafka → Spark Structured Streaming → Delta → PostgreSQL,
  avec checkpoints, déduplication et quarantaine.
- **Réconciliation** : les 3 dernières heures sont vues deux fois (batch et speed) ;
  `serving.reconciliation` publie l'écart et un statut `OK / WARN / ALERT`.
- **Kappa rejeté** : la logique de KPI et de features ML est plus lisible en batch sur
  18 mois, et le rejeu Kafka de 18 mois n'apporterait aucun gain (documenté dans
  `docs/ARCHITECTURE.md`).

## 3. Démarrage rapide

Prérequis : Docker Desktop (≥ 8 Go de RAM alloués), ~12 Go d'espace disque.

```bash
cd voltpredict
docker compose build              # construit l'image unique voltpredict/stack
docker compose up -d postgres minio kafka kafka-connect mlflow airflow
docker compose up bootstrap       # one-shot : données, seed ops, topics, Debezium, 1er run DAG
docker compose up -d streaming simulator superset grafana
```

Le bootstrap est idempotent : il régénère les données si elles ont plus de 12 h
(`FORCE_REGENERATE=true` pour forcer).

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Superset | http://localhost:8088 | `admin` / `admin` |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| MLflow | http://localhost:5000 | — |
| MinIO (console) | http://localhost:9001 | `minio` / `minio123` |
| Kafka Connect | http://localhost:8083 | — |
| PostgreSQL | `localhost:5432` | `voltpredict` / `voltpredict` |
| Kafka (externe) | `localhost:9092` | — |

Bases PostgreSQL : `ops` (source CDC), `serving` (restitution), `governance`
(catalogue/RGPD), plus `airflow`, `superset`, `mlflow` (métadonnées d'outils).

## 4. Pipeline quotidien (DAG `voltpredict_daily`)

```
ingest_to_bronze → build_silver → gx_silver → build_gold
  → build_features → train → score → gx_gold
  → reconcile → export_serving → build_catalog
```

| Tâche | Script | Sortie |
|---|---|---|
| `ingest_to_bronze` | `jobs/batch/ingest_to_bronze.py` | `bronze/*` (Delta, colonnes texte) |
| `build_silver` | `jobs/batch/build_silver.py` | `silver/sessions_history`, dimensions, quarantaine |
| `gx_silver` | `jobs/quality/run_gx.py --layer silver` | `serving.quality_results` |
| `build_gold` | `jobs/batch/build_gold.py` | `gold/fact_sessions`, `cube_usage`, `kpi_station_daily`, `station_hourly_usage` |
| `build_features` | `jobs/ml/build_features.py` | `gold/ml_availability_dataset` (~300 k lignes) |
| `train` | `jobs/ml/train.py` | MLflow (2 runs) + alias `champion` + `serving.model_metrics` |
| `score` | `jobs/ml/score.py` | `gold/predictions_latest` + `serving.predictions_latest` |
| `gx_gold` | `jobs/quality/run_gx.py --layer gold` | `serving.quality_results` |
| `reconcile` | `jobs/batch/reconcile.py` | `gold/reconciliation`, `serving.reconciliation` |
| `export_serving` | `jobs/batch/export_serving.py` | `serving.cube_usage`, `kpi_station_daily`, `station_hourly_usage` |
| `build_catalog` | `jobs/governance/build_catalog.py` | `governance.*`, `docs/CATALOG.md` |

Un second DAG, `voltpredict_streaming_watchdog` (toutes les 5 min), vérifie la fraîcheur
des tables temps réel (`jobs/monitoring/check_freshness.py`).

## 5. Le modèle de prédiction

- **Cible** : `label_available = 1` si la borne est disponible (ni en session, ni en panne)
  au créneau *t + 30 min*, `0` sinon.
- **Granularité** : 400 bornes × créneaux de 30 min sur 06:00–22:30, 150 jours,
  échantillon déterministe 14 % (`pmod(xxhash64(cp_id, slot_idx), 100) < 14`).
- **Features** (sans fuite : uniquement passé / présent) : heure et jour cycliques,
  type de jour (week-end, férié), profil de la borne (durée et énergie moyennes,
  part de sessions longues), occupation de la station et de la borne, sessions
  démarrées sur 2 h / 24 h / 7 j, panne active, puissance, tarif, type de connecteur.
- **Découpage temporel** : 70 % train / 15 % validation / 15 % test (quantiles sur `slot_idx`).
- **Modèles** : régression logistique régularisée (baseline) vs `GBTClassifier`
  (30 itérations, profondeur 5) — volontairement légers pour un entraînement en dizaines
  de secondes.
- **Sélection** : meilleure AUC ROC sur validation, rapport complet sur test,
  enregistrement dans le registre MLflow et promotion de l'alias `champion`.
- **Scoring** : `score.py` recharge le champion, prédit le créneau suivant et publie
  `serving.predictions_latest` (probabilité, classe, niveau de risque) pour Superset
  et Grafana.

Artefacts produits : `docs/figures/ml_metrics.json`, `ml_roc_curve.png`,
`ml_confusion_matrix.png`, `ml_feature_importance.png`.

## 6. Qualité des données

`jobs/quality/expectations/suites.yml` : 14 suites Great Expectations (SparkDF),
exécutées à l'entrée de Silver et sur Gold.

- Complétude, unicité, formats (`^CP-\d{4}$`), plages de valeurs, cohérence temporelle,
  fraîcheur, distribution de la cible ML.
- Une suite `critical: true` en échec fait échouer la tâche Airflow (exit 1).
- Les tables temps réel encore vides au premier run sont ignorées (`allow_empty: true`).
- Rapport : `docs/quality/quality_report.json` + `serving.quality_results`.

## 7. Gouvernance et RGPD

- `governance/catalog.yml` : ~40 tables (Delta + PostgreSQL) avec couche, format,
  propriétaire, classification, rétention ; publié dans `governance.catalog_tables`
  et `docs/CATALOG.md`.
- `governance/rgpd.yml` : 5 traitements, bases légales, durées de conservation,
  matrice d'accès, ~52 liens de lignage.
- **Minimisation** : les données personnelles (nom, e-mail, téléphone des abonnés)
  restent dans `ops.subscribers` et ne sont **jamais** ingérées dans le lakehouse.
  Seul un `subscriber_key` pseudonymisé circule dans Bronze/Silver/Gold.
- Droits des personnes, rétention, sécurité (rôles `superset_ro` / `grafana_ro` en
  lecture seule, aucun accès direct au lakehouse) : `docs/GOUVERNANCE_RGPD.md`.
- Décision automatisée : le score de disponibilité est une **aide à la décision**
  (art. 22 RGPD), jamais une décision opposable à un conducteur.

## 8. Restitution

**Superset** (analyse batch) — deux dashboards provisionnés par
`superset/init_superset.py` :

1. *VoltPredict — Pilotage du réseau* : volumes, énergie, revenu, taux d'utilisation,
   sessions par ville, revenu par tranche horaire, énergie par classe de puissance,
   évolution quotidienne, heures les plus chargées, top stations, risque de disponibilité.
2. *VoltPredict — Modèles, qualité et gouvernance* : performances MLflow, runs,
   réconciliation Lambda, contrôles Great Expectations, catalogue, registre RGPD.

**Grafana** (temps réel, rafraîchissement court) — deux dashboards provisionnés :

1. *VoltPredict — Temps réel* (`vp-realtime`) : bornes disponibles / en charge / en panne,
   énergie et sessions par quart d'heure, flux d'événements, répartition des statuts,
   bornes à risque, dernier état connu de chaque borne.
2. *VoltPredict — Santé du pipeline* (`vp-health`) : fraîcheur, disponibilité, taux de
   succès GX, heures réconciliées, runs de modèle, latence des jobs, volumes, journal.

## 9. Contrôles utiles

```bash
# Connecteur Debezium
curl -s http://localhost:8083/connectors/voltpredict-ops-cdc/status | jq

# Topics Kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list

# Tables temps réel
docker compose exec postgres psql -U voltpredict -d serving -c "select * from serving.realtime_kpi_minute order by minute_ts desc limit 5;"

# Réconciliation Lambda
docker compose exec postgres psql -U voltpredict -d serving -c "select * from serving.reconciliation order by hour_ts desc;"

# Dernières prédictions
docker compose exec postgres psql -U voltpredict -d serving -c "select city, charge_point_id, prob_available, risk_level from serving.predictions_latest order by prob_available limit 10;"

# Qualité
docker compose exec postgres psql -U voltpredict -d serving -c "select layer, table_name, success_rate, success from serving.quality_results order by run_ts desc limit 15;"

# Relancer un job à la main
docker compose exec airflow /opt/venv-jobs/bin/python /opt/voltpredict/jobs/ml/train.py

# Reinitialiser le flux temps reel (demo) : purge Delta MinIO + tables serving
docker compose exec airflow env PYTHONPATH=/opt/voltpredict /opt/venv-jobs/bin/python /opt/voltpredict/docker/reset_realtime.py
docker compose exec postgres psql -U voltpredict -d serving -c "TRUNCATE serving.realtime_kpi_minute, serving.realtime_charger_status;"
```

## 10. Organisation du dépôt

```
voltpredict/
├── docker-compose.yml          # 12 services (10 longs + 2 one-shot), image unique voltpredict/stack
├── docker/Dockerfile           # Airflow + JRE 17 + venv jobs (Spark/Delta/GX/MLflow)
├── requirements-jobs.txt
├── config/settings.py          # configuration centrale (env surchargeable)
├── postgres/init/              # rôles, DDL ops / serving / governance, grants
├── data-generator/             # génération historique, seed ops, simulateur temps réel
├── bootstrap/bootstrap.py      # séquence de démarrage one-shot
├── jobs/
│   ├── batch/                  # bronze, silver, gold, reconcile, export_serving
│   ├── ml/                     # features, build_features, train, score
│   ├── streaming/              # pipeline Kafka → Delta → PostgreSQL
│   ├── quality/                # suites + runner Great Expectations
│   ├── governance/             # catalogue + registre RGPD
│   └── monitoring/             # fraîcheur temps réel
├── airflow/dags/               # DAG quotidien + watchdog streaming
├── superset/                   # config + provisionnement datasets/charts/dashboards
├── grafana/                    # provisioning + 2 dashboards JSON
├── debezium/                   # configuration du connecteur Postgres
├── governance/                 # catalog.yml + rgpd.yml
├── data/batch/                 # jeu historique généré (CSV, meta, replay)
└── docs/                       # proposition, architecture, rapport, soutenance, RGPD, démo
```

## 11. Livrables

| Livrable | Fichier |
|---|---|
| Fiche proposition (1 page) | `docs/FICHE_PROPOSITION.md` / `.docx` |
| Rapport technique (15–20 pages) | `docs/RAPPORT_TECHNIQUE.md` / `.docx` |
| Support de soutenance (12–13 slides) | `docs/SOUTENANCE.md` / `.pptx` |
| Fiche de contribution individuelle | `docs/FICHE_CONTRIBUTION.md` |
| Dossier gouvernance / RGPD | `docs/GOUVERNANCE_RGPD.md` |
| Architecture détaillée | `docs/ARCHITECTURE.md` |
| Scénario de démonstration | `docs/DEMO.md` |
| Catalogue de données | `docs/CATALOG.md` (généré) |
| Rapport qualité | `docs/quality/quality_report.json` (généré) |

## 12. Limites assumées

- Jeu de données **synthétique** calibré sur des ordres de grandeur réels ; le simulateur
  ne remplace pas un flux OCPP de production.
- Le mode `local[4]` de Spark et un unique broker Kafka suffisent à démontrer la
  distribution, pas à absorber une charge de production.
- Le modèle prédit un horizon unique de 30 min ; un horizon multiple (15/30/60 min)
  serait la suite naturelle.
- La réconciliation compare deux chemins sur 3 heures : elle détecte les dérives,
  elle ne corrige pas automatiquement.
