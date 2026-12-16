# Architecture VoltPredict

**Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef

Document de référence : choix d'architecture, description des couches, flux de données,
garanties de traitement et arbitrages. Les diagrammes sont générés par
`docs/figures/make_architecture.py` (`python docs/figures/make_architecture.py`).

---

## 1. Vue d'ensemble

![Architecture VoltPredict](figures/architecture.png)

VoltPredict est une plateforme **Lambda** déployée intégralement par un `docker-compose`
unique (12 services, dont 2 one-shot). Trois plans :

1. **Plan d'ingestion** — Kafka (KRaft) reçoit deux familles de flux : les événements
   terrain `ev.*` produits par le simulateur OCPP, et les flux CDC `ops.public.*`
   produits par Debezium à partir de la base opérationnelle PostgreSQL.
2. **Plan de stockage et de traitement** — un lakehouse Delta sur MinIO organisé en
   médaillon (Bronze / Silver / Gold), traité par Spark en batch (Airflow) et en
   streaming continu.
3. **Plan de restitution et de gouvernance** — PostgreSQL `serving` expose des tables
   prêtes à consommer, PostgreSQL `governance` porte le catalogue et le registre RGPD ;
   Superset et Grafana ne lisent que ces schémas, via des comptes en lecture seule.

## 2. Pourquoi Lambda plutôt que Kappa

| Critère | Lambda (retenu) | Kappa |
|---|---|---|
| Historique 18 mois | Rejeu batch depuis les CSV, reproductible, borné en coût | Nécessite une rétention Kafka de 18 mois ou un rejeu ad hoc |
| Features ML (fenêtres 24 h / 7 j) | Spark SQL batch, lisible et testable | État keyed par borne, fenêtres glissantes coûteuses, plus difficile à auditer |
| Latence de décision | Temps réel par le chemin speed | Identique |
| Reprise sur incident | Relance du DAG (idempotent, Delta MERGE) | Repositionnement d'offset, re-calcul complet de l'état |
| Coût d'exploitation local | Deux chemins mais un seul code Spark | Un seul code mais un état distribué permanent |
| Confiance dans les chiffres | **Réconciliation horaire batch/speed** sur 3 h | Pas de contre-vérification indépendante |

Le point décisif est le dernier : l'architecture Lambda fournit **deux mesures**
**indépendantes** de la même réalité (les sessions des 3 dernières heures), ce qui permet
de publier un écart et un statut (`OK`, `WARN`, `ALERT`) dans `serving.reconciliation`.
En Kappa, il n'existe qu'un seul chemin : une dérive silencieuse n'est détectable que
par des tests, pas par comparaison.

Le surcoût du Lambda (double implémentation de l'agrégation) est contenu : le chemin
speed ne calcule qu'un agrégat minute (`gold.realtime_kpi_minute`) alors que le batch
calcule le modèle en étoile complet et le cube analytique.

## 3. Couche d'ingestion

### 3.1 Sources batch

`data-generator/generate_history.py` produit un historique de **540 jours**
(2025-06-23 → 2026-12-15) :

| Fichier | Contenu | Volume |
|---|---|---|
| `sessions_history.csv` | sessions de recharge (début, fin, énergie, coût, statut, `subscriber_key`) | 675 646 lignes brutes → 673 626 valides |
| `fault_intervals.csv` | intervalles de panne par borne | 246 |
| `stations.csv` | 100 stations (ville, type, coordonnées) | 100 |
| `charge_points.csv` | 400 points de charge (puissance, connecteur, tarif) | 400 |
| `tariffs.csv` | grilles tarifaires | 4 |
| `holidays.csv` | jours fériés français | 5 ans |
| `replay_events.jsonl` | événements des 3 dernières heures, rejoués sur Kafka | 500 |
| `seed/subscribers.csv` | 25 000 abonnés (seed de `ops.subscribers`) | 25 000 |

Le générateur injecte volontairement **2 020 lignes sales** (doublons, énergie négative,
horodatages incohérents, identifiants malformés) pour que la couche Silver et Great
Expectations aient quelque chose à rejeter.

### 3.2 Flux temps réel

```
simulator.py ──► Kafka ev.charger_status ─┐
             ──► Kafka ev.session_events ─┤
                                          ├─► Spark Structured Streaming
ops (PostgreSQL) ──► Debezium ──► Kafka   │
                        ops.public.charge_points / tariffs / maintenance_orders ─┘
```

- **Topics** : `ev.charger_status`, `ev.session_events`, `ops.public.charge_points`,
  `ops.public.tariffs`, `ops.public.maintenance_orders` (3 partitions chacun).
- **Debezium** (`debezium/connector_postgres.json`) : connecteur `pgoutput`, snapshot
  initial des 400 bornes, `topic.prefix = ops`, transformations `unwrap` + extraction
  de `__op`, `__source_ts_ms`, `__source_lsn`, `__deleted`.
- **Simulateur** : accéléré ×60 (1 h réelle = 1 min), heartbeat toutes les 15 min
  simulées, pannes et sessions réalistes ; il rejoue d'abord `replay_events.jsonl`
  (les 3 heures de recouvrement) puis génère en continu.

## 4. Lakehouse médaillon

```
s3a://lakehouse/
├── bronze/   events_raw, cdc_raw, sessions_batch_raw, faults_batch_raw,
│             stations_batch_raw, charge_points_batch_raw, tariffs_batch_raw, holidays_batch_raw
├── silver/   sessions_history, fault_intervals, dim_stations, dim_charge_points,
│             dim_tariffs, holidays, maintenance_orders, charger_status_events,
│             session_events, quarantine_*
├── gold/     fact_sessions, dim_charge_point, kpi_station_daily, station_hourly_usage,
│             cube_usage, ml_availability_dataset, predictions_latest,
│             realtime_kpi_minute, charger_status_current, reconciliation_hourly
└── _checkpoints/  checkpoints Spark Structured Streaming
```

| Couche | Rôle | Règles |
|---|---|---|
| **Bronze** | copie brute + métadonnées d'ingestion (`_ingested_at`, `_source_file`, `_batch_id`) | aucune transformation métier, colonnes typées en texte pour le batch |
| **Silver** | nettoyage, typage, déduplication, quarantaine, dimensions en `MERGE` | une ligne = un objet métier ; les dimensions acceptent les mises à jour CDC |
| **Gold** | modèle en étoile, cube analytique, KPI, dataset ML, prédictions, agrégats temps réel | agrégations métier, prêtes à consommer |

**Delta Lake** apporte les garanties transactionnelles (ACID), le time travel (audit et
rejeu), `MERGE` pour les upserts idempotents et le schéma évolutif. Les écritures batch
sont idempotentes par `batch_id` : relancer une tâche ne duplique rien.

## 5. Traitements

### 5.1 Batch (Airflow, quotidien 02:00)

```
ingest_to_bronze → build_silver → gx_silver → build_gold → build_features
  → train → score → gx_gold → reconcile → export_serving → build_catalog
```

`LocalExecutor`, 4 tâches en parallèle au maximum, `catchup=False`, `retries=1`.

### 5.2 Speed (conteneur `streaming`, continu)

Quatre requêtes Spark Structured Streaming dans une seule application :

1. Kafka `ev.*` → `bronze/events_raw` (append, checkpoint Delta).
2. Kafka `ops.*` → `bronze/cdc_raw` (append).
3. `bronze/events_raw` → `silver/charger_status_events` + `silver/session_events`
   (déduplication par `event_id`, quarantaine des invalides) + agrégat minute dans
   `gold/realtime_kpi_minute` + écriture PostgreSQL (`serving.realtime_kpi_minute`,
   `serving.realtime_charger_status`).
4. `bronze/cdc_raw` → `silver/dim_charge_points`, `silver/dim_tariffs`,
   `silver/maintenance_orders` (`MERGE` par clé) + upsert PostgreSQL.

Garanties : *exactly-once* par checkpoint + déduplication applicative, *at-least-once*
sur la sortie PostgreSQL (upsert par clé), `trigger(availableNow=False)` avec
`processingTime="20 seconds"`.

### 5.3 Réconciliation Lambda

`jobs/batch/reconcile.py` sélectionne la fenêtre `[floor_hour(max(end_ts)) - 3 h,
floor_hour(max(end_ts)))`, agrège les sessions batch (`gold/fact_sessions`) et les
sessions vues par le flux (`gold/realtime_kpi_minute`), puis publie par heure :

- `batch_sessions` / `stream_sessions`, `sessions_diff_pct` ;
- `batch_energy_kwh` / `stream_energy_kwh`, `energy_diff_pct` ;
- `status` : `OK` (< 2 %), `WARN` (< 10 %), `ALERT` (≥ 10 %) ou `EN_ATTENTE`.

## 6. Modèle de données Gold

Modèle en étoile + cube :

- `gold.dim_charge_point` — dimension dénormalisée borne + station (ville, type,
  puissance, connecteur, tarif).
- `gold.fact_sessions` — une ligne par session terminée (durée, énergie, revenu,
  créneaux, `subscriber_key` pseudonymisé).
- `gold.station_hourly_usage` — occupation horaire par station.
- `gold.kpi_station_daily` — sessions, énergie, revenu, minutes occupées et de panne,
  taux d'utilisation, taux de disponibilité.
- `gold.cube_usage` — cube `GROUPING SETS` sur ville × station × classe de puissance ×
  tranche horaire × type de jour (Spark SQL).

## 7. Machine learning

Voir `README.md` §5. Chaîne : `build_features` → `train` (MLflow, 2 candidats) →
`score` (alias `champion`) → `serving.predictions_latest`.

Point d'architecture important : le **scoring est un job batch** relancé par Airflow et
non une API temps réel. Justification : l'horizon de décision est de 30 minutes, une
actualisation toutes les 15 minutes suffit ; un service d'inférence en ligne serait un
composant supplémentaire sans valeur ajoutée pour ce besoin.

## 8. Restitution

- **Superset** (batch, PostgreSQL `serving` + `governance`, utilisateur `superset_ro`) :
  deux dashboards provisionnés par code (`superset/init_superset.py`) — datasets,
  métriques SQL, graphiques et mise en page.
- **Grafana** (temps réel, utilisateur `grafana_ro`) : deux dashboards JSON versionnés,
  rafraîchissement 30 s, seuils colorés sur la disponibilité et la fraîcheur.

## 9. Sécurité et gouvernance

| Mesure | Mise en œuvre |
|---|---|
| Moindre privilège | `superset_ro` et `grafana_ro` : `SELECT` uniquement sur `serving` et `governance` |
| Cloisonnement | `ops` (nominatif) séparée du lakehouse ; identités jamais ingérées |
| Pseudonymisation | `subscriber_key = sha256(salt ‖ subscriber_id)[:16]` |
| Traçabilité | catalogue `governance.catalog_tables` / `catalog_columns`, lineage `governance.lineage` |
| Conformité | registre RGPD `governance.rgpd_register`, politique de rétention `governance.retention_policy`, matrice d'accès `governance.access_matrix` |
| Audit des modèles | MLflow (paramètres, métriques, artefacts, versions, alias `champion`) |

## 10. Dimensionnement et limites

| Service | Limite mémoire | Justification |
|---|---|---|
| airflow | 5 Go | Spark driver `local[3]`, 3 Go de heap |
| streaming | 4 Go | Spark driver 2 Go + micro-lots |
| superset | 2,5 Go | gunicorn 2 workers |
| kafka / kafka-connect | 1,5 Go chacun | broker unique KRaft + Connect |
| bootstrap | 2 Go | génération CSV + appels API |
| postgres / minio | 1 Go / 768 Mo | volumes locaux |
| mlflow / simulator / grafana | 1 Go / 1 Go / 512 Mo | services légers |

Limites assumées : broker unique (pas de réplication réelle), Spark en `local[4]`
(distribution simulée par parallélisme de partitions), dataset synthétique, horizon de
prédiction unique. Ces choix sont adaptés à une démonstration locale reproductible et
sont explicités dans le rapport technique.
