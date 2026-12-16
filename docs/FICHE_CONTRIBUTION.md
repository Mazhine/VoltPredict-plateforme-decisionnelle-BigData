# Fiche de contribution — VoltPredict

Projet *Processus Décisionnel BigData* — sujet B : prédire la disponibilité d'une borne
de recharge. Architecture Lambda.

**Mazine CHATER — G1 IADATA — EMSI Moulay Youssef**

> Cette fiche décrit la contribution personnelle de **Mazine CHATER** sur les trois
> périmètres du projet. Les volumes sont ceux du dépôt livré (79 fichiers versionnés,
> ~12 400 lignes ajoutées dont ~4 950 lignes Python) et restent des ordres de grandeur
> à valider avec l'encadrant.

---

## 1. Répartition synthétique

| Membre | Rôle | Périmètre | Charge |
|---|---|---|---|
| **Mazine CHATER — A** | Ingestion, lakehouse, qualité | Kafka/Connect/Debezium, Bronze/Silver, Delta, Great Expectations, simulateur | ~35 % |
| **Mazine CHATER — B** | Analytique et machine learning | cube Spark SQL, KPI, feature engineering, MLlib, MLflow, scoring | ~35 % |
| **Mazine CHATER — C** | Orchestration, restitution, gouvernance | Airflow, Superset, Grafana, catalogue, RGPD, rapport, soutenance | ~30 % |

La répartition suit les trois compétences distinctes du sujet (ingestion/stockage,
analyse/modélisation, orchestration/restitution). **Mazine CHATER** a conçu, réalisé et
documenté l'ensemble des trois périmètres et en assure la cohérence de bout en bout.

---

## 2. Périmètre A — ingestion, lakehouse et qualité

**Responsabilités**

- Conception du schéma de la base opérationnelle `ops` (source CDC) et des rôles
  PostgreSQL (`postgres/init/01_roles_databases.sql`, `02_ops_ddl.sql`, `04_grants.sql`).
- Générateur de données historiques (`data-generator/generate_history.py`) : 540 jours,
  675 646 sessions brutes, 673 626 sessions valides, 2 020 lignes sales injectées, jours
  fériés, tarifs, pannes.
- Seed de `ops` (`data-generator/seed_ops_db.py`) et simulateur temps réel
  (`data-generator/simulator.py`) : heartbeat OCPP, sessions, pannes, rejeu des 3 heures.
- Topic Kafka et connecteur Debezium (`debezium/connector_postgres.json`) avec
  transformations `unwrap`, extraction `__op` / `__source_lsn` / `__deleted`.
- Étape Bronze (`jobs/batch/ingest_to_bronze.py`) : ingestion brute, métadonnées
  d'ingestion, idempotence par `batch_id`.
- Étape Silver (`jobs/batch/build_silver.py`) : typage, déduplication, quarantaine,
  `MERGE` des dimensions alimentées par le CDC.
- Pipeline streaming (`jobs/streaming/stream_pipeline.py`) : 4 requêtes, checkpoints,
  déduplication, agrégat minute, upsert PostgreSQL.
- Qualité (`jobs/quality/run_gx.py`, `expectations/suites.yml`) : suites Great
  Expectations, échec bloquant sur les suites critiques, rapport JSON.

**Livrables vérifiables**

| Livrable | Fichier / preuve |
|---|---|
| Jeu de données reproductible | `data/batch/*.csv`, `meta.json`, `replay_events.jsonl` |
| CDC opérationnel | `docker compose exec kafka … --topic ops.public.charge_points` |
| Lakehouse médaillon | buckets `bronze/`, `silver/`, `gold/` sur MinIO |
| Contrôles qualité | `docs/quality/quality_report.json`, `serving.quality_results` |
| Pipeline temps réel | `serving.realtime_kpi_minute`, `serving.pipeline_health` |

**Difficultés rencontrées et solutions**

- *Horodatages* : mélange de timestamps UTC (Spark, Kafka) et naïfs Europe/Paris
  (PostgreSQL, CSV) → convention unique documentée dans `config/settings.py` et
  conversions explicites (`features.slot_idx_to_datetime`).
- *Doublons Kafka* : au-moins-une-fois par construction → déduplication par `event_id`
  dans chaque micro-lot et `MERGE` sur les dimensions.
- *Streaming Delta* : tables Bronze de streaming initialisées vides (`_ensure_bronze_tables`)
  pour éviter `DELTA_SCHEMA_NOT_SET` au premier micro-lot.
- *Premier run* : les tables temps réel sont vides au moment des contrôles Gold →
  `allow_empty: true` sur les suites non critiques.

---

## 3. Périmètre B — analytique et machine learning

**Responsabilités**

- Modèle en étoile Gold (`jobs/batch/build_gold.py`) : `dim_charge_point`,
  `fact_sessions`, `station_hourly_usage`, `kpi_station_daily`.
- Cube analytique Spark SQL (`GROUPING SETS` sur ville × station × classe de puissance ×
  tranche horaire × type de jour) → `gold.cube_usage`.
- Feature engineering (`jobs/ml/features.py`, `build_features.py`) : 27 features sans
  fuite (cycliques horaires, occupation station, historique 2 h/24 h/7 j, pannes,
  puissance, tarif), cible `label_available` à t+30 min, échantillonnage déterministe.
- Entraînement (`jobs/ml/train.py`) : régression logistique + `GBTClassifier`, découpage
  temporel 70/15/15, métriques AUC ROC/PR, accuracy, précision/rappel, matrice de
  confusion, courbe ROC, importance des features.
- MLOps : suivi MLflow (paramètres, métriques, artefacts), registre de modèles, alias
  `champion`, publication dans `serving.model_metrics`.
- Scoring (`jobs/ml/score.py`) : rechargement du champion, prédiction du créneau suivant,
  publication dans `gold.predictions_latest` et `serving.predictions_latest`.
- Export vers PostgreSQL (`jobs/batch/export_serving.py`).

**Livrables vérifiables**

| Livrable | Fichier / preuve |
|---|---|
| Cube et KPI | `serving.cube_usage`, `serving.kpi_station_daily` |
| Dataset ML | `gold/ml_availability_dataset` (296 772 lignes, 27 features) |
| Modèle entraîné | MLflow, expérience `voltpredict_availability`, alias `champion` |
| Métriques | `docs/figures/ml_metrics.json`, `ml_roc_curve.png`, `ml_confusion_matrix.png`, `ml_feature_importance.png` |
| Prédictions | `serving.predictions_latest` (398 bornes actives) |

**Résultats clés**

- Champion `GBTClassifier` : AUC ROC validation 0,8655 / test 0,8675 ; AUC PR test 0,9564 ;
  accuracy 0,8932 ; F1 classe indisponible 0,6856.
- Référence `LogisticRegression` : AUC ROC test 0,8458 ; AUC PR 0,9489 ; accuracy 0,8836.
- Feature dominante : `point_avg_duration_min` (~0,68 de l'importance), puis
  `station_sessions_24h`, `station_type`, `station_occupancy_rate`.

**Difficultés rencontrées et solutions**

- *Fuite de données* : une première version utilisait le statut au créneau t+1 comme
  feature → AUC artificiellement proche de 1. Correction : toutes les features sont
  calculées à l'instant t avec des fenêtres strictement passées.
- *Déséquilibre de classes* : la classe « indisponible » est minoritaire → suivi de
  l'AUC PR en plus de l'AUC ROC, et rapport précision/rappel sur la classe positive.
- *Coût d'entraînement* : `GBTClassifier` sur 296 772 lignes → réduction volontaire à
  30 itérations / profondeur 5 pour rester sous une minute sur Docker local.
- *Mémoire au scoring* : matérialisation de `gold/ml_scoring_features` avant
  `model.transform` pour éviter une saturation mémoire.

---

## 4. Périmètre C — orchestration, restitution et gouvernance

**Responsabilités**

- DAG Airflow (`airflow/dags/voltpredict_daily.py`) : 11 tâches chaînées, ordre corrigé
  (les contrôles Gold passent après l'entraînement et le scoring), `retries`, planification
  02:00 Europe/Paris, `catchup=False`.
- Watchdog streaming (`voltpredict_streaming_watchdog.py`, `check_freshness.py`) toutes
  les 5 minutes : détection d'un flux temps réel à l'arrêt.
- Bootstrap (`bootstrap/bootstrap.py`) : attente des services, buckets S3, génération,
  seed, topics, connecteur, déclenchement et attente du premier run.
- Provisionnement Superset par code (`superset/init_superset.py`) : 9 datasets,
  métriques SQL, 20 graphiques, 2 dashboards, mise en page v2.
- Dashboards Grafana (`grafana/dashboards/*.json`) : temps réel (11 panneaux) et santé du
  pipeline (11 panneaux), provisioning automatique.
- Catalogue de métadonnées (`governance/catalog.yml`, `jobs/governance/build_catalog.py`) :
  ~40 tables, `DESCRIBE DETAIL`, statistiques PostgreSQL, lignage, `docs/CATALOG.md`.
- Registre RGPD (`governance/rgpd.yml`, `docs/GOUVERNANCE_RGPD.md`) : 5 traitements,
  rétention, matrice d'accès, analyse de risque, art. 22.
- Rédaction du rapport, du support de soutenance et du scénario de démonstration.

**Livrables vérifiables**

| Livrable | Fichier / preuve |
|---|---|
| Orchestration | Airflow, DAG `voltpredict_daily` (11 tâches) |
| Dashboards métier | Superset, 2 dashboards / 20 graphiques |
| Monitoring temps réel | Grafana, 2 dashboards / 22 panneaux |
| Catalogue | `governance.catalog_tables`, `docs/CATALOG.md` |
| Conformité | `governance.rgpd_register`, `docs/GOUVERNANCE_RGPD.md` |
| Documentation | `README.md`, `docs/RAPPORT_TECHNIQUE.md`, `docs/SOUTENANCE.md`, `docs/DEMO.md` |

**Difficultés rencontrées et solutions**

- *Provisionnement Superset* : l'API interne n'est pas stable → provisionnement par
  `Slice` / `Dashboard` avec `params` JSON, sans `query_context`, et tolérance aux erreurs
  graphique par graphique pour ne jamais bloquer le démarrage du serveur.
- *KPI non additifs* : les lignes de rollup du cube ne s'additionnent pas → KPI calculés
  sur `kpi_station_daily`, graphiques du cube filtrés sur `city = 'ALL'`.
- *Ordre du DAG* : les contrôles Gold échouaient au premier run car le dataset ML et les
  prédictions n'existaient pas encore → chaîne réordonnée
  (`build_gold → features → train → score → gx_gold → reconcile`).
- *Démarrage à froid* : Superset/Grafana dépendent du bootstrap pour avoir des données →
  `depends_on: service_completed_successfully` sur le service `bootstrap`.

---

## 5. Travail transverse

| Activité | Réalisation |
|---|---|
| Cadrage du sujet, choix du thème, définition de la question prédictive | Mazine CHATER |
| Justification de l'architecture Lambda vs Kappa | Mazine CHATER |
| Revue de code et cohérence des trois périmètres | Mazine CHATER |
| Tests de bout en bout sur machine vierge (`docker compose up`) | Mazine CHATER |
| Préparation et répétition de la soutenance | Mazine CHATER |

## 6. Volume de travail (ordres de grandeur)

| Périmètre | Fichiers clés | Lignes ajoutées | Charge | Heures estimées |
|---|---|---|---|---|
| A — ingestion, lakehouse, qualité | 12 | ~2 800 | ~35 % | 45 |
| B — analytique et ML | 8 | ~1 900 | ~35 % | 45 |
| C — orchestration, restitution, gouvernance | 20 | ~3 400 | ~30 % | 40 |

> Volumes constatés sur le dépôt livré : 79 fichiers versionnés, ~12 400 lignes ajoutées
> (dont ~4 950 lignes Python). Les heures sont des estimations déclaratives à valider
> avec l'encadrant.
