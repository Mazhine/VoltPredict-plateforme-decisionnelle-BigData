# Rapport technique — VoltPredict

**Prédire la disponibilité d'une borne de recharge pour véhicules électriques**

**Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef

Projet *Processus Décisionnel BigData* — sujet B — décembre 2026

---

## Table des matières

1. [Contexte et problématique](#1-contexte-et-problématique)
2. [Question prédictive et indicateurs](#2-question-prédictive-et-indicateurs)
3. [Sources de données et volumétrie](#3-sources-de-données-et-volumétrie)
4. [Architecture : Lambda plutôt que Kappa](#4-architecture--lambda-plutôt-que-kappa)
5. [Ingestion : batch, flux et CDC](#5-ingestion--batch-flux-et-cdc)
6. [Lakehouse médaillon](#6-lakehouse-médaillon)
7. [Qualité des données](#7-qualité-des-données)
8. [Analytique : modèle en étoile et cube Spark SQL](#8-analytique--modèle-en-étoile-et-cube-spark-sql)
9. [Machine learning](#9-machine-learning)
10. [Orchestration et MLOps](#10-orchestration-et-mlops)
11. [Restitution : Superset et Grafana](#11-restitution--superset-et-grafana)
12. [Gouvernance et conformité RGPD](#12-gouvernance-et-conformité-rgpd)
13. [Limites, coûts et perspectives](#13-limites-coûts-et-perspectives)
14. [Conclusion](#14-conclusion)
15. [Annexes](#15-annexes)

---

## 1. Contexte et problématique

### 1.1 Le terrain

Le marché de la recharge publique de véhicules électriques est passé d'une logique
d'équipement à une logique d'exploitation. Un opérateur qui exploite quelques centaines
de points de charge doit désormais arbitrer trois choses simultanément : la
**disponibilité** perçue par le conducteur, la **rentabilité** de chaque borne et la
**maintenance** préventive. Ces trois objectifs se mesurent sur les mêmes données — les
sessions de recharge et l'état des bornes — mais à des horizons différents : le passé
pour la rentabilité, l'instant pour la supervision, les trente prochaines minutes pour
la disponibilité.

Dans notre scénario, l'opérateur gère **100 stations** et **400 bornes** réparties dans
quatre agglomérations. Chaque borne publie son état (disponible, en charge, en panne,
en maintenance, hors ligne) toutes les quinze minutes et à chaque changement d'état.
Chaque session produit un événement de début et un événement de fin. Les référentiels
(stations, bornes, tarifs) et les ordres de maintenance vivent dans un système
opérationnel PostgreSQL.

### 1.2 Le problème

Le système actuel est **descriptif** : il affiche l'état courant des bornes. Il ne répond
pas à la question que se pose réellement le conducteur (« est-ce que je trouverai une
borne libre si j'arrive dans vingt minutes ? ») ni à celle de l'exploitant
(« quelles bornes vont saturer ou tomber en panne à l'heure de pointe ? »). Les
conséquences sont mesurables : abandons de charge, files d'attente, revenu non réalisé,
interventions subies au lieu d'être planifiées.

Le problème posé est donc **décisionnel** : il faut transformer un flux d'événements
techniques et un historique de sessions en une **probabilité de disponibilité à court**
**terme, par borne**, dans un délai compatible avec la décision (« partir maintenant ou
attendre »). Cela impose une plateforme capable d'ingérer en continu, de conserver
l'historique, de contrôler la qualité, d'entraîner un modèle et de restituer le résultat
à deux populations différentes : l'exploitation et le conducteur.

### 1.3 Objectifs du projet

1. Collecter et historiser les données d'usage et d'état des bornes (batch + temps réel + CDC).
2. Construire un lakehouse fiable, contrôlé et documenté.
3. Produire les indicateurs d'exploitation (utilisation, énergie, revenu, pannes).
4. Entraîner un modèle de prédiction de disponibilité à trente minutes et l'exposer.
5. Orchestrer l'ensemble, tracer les modèles et restituer dans deux outils adaptés.
6. Démontrer la conformité RGPD sur des données partiellement personnelles.

## 2. Question prédictive et indicateurs

### 2.1 Formulation

Pour chaque borne *b* et chaque créneau de 30 minutes *t* (heures d'ouverture 06:00–22:30) :

> **`label_available(b, t) = 1`** si la borne *b* est disponible — c'est-à-dire ni en
> session, ni en panne — au créneau *t + 30 min*, **`0`** sinon.

La cible est construite à partir de l'occupation réelle des créneaux suivants ; les
features sont calculées uniquement à partir d'information disponible à l'instant *t*.
C'est un problème de **classification binaire déséquilibrée** (la classe « indisponible »
est minoritaire), résolu par un modèle supervisé léger.

### 2.2 Indicateurs

| Famille | Indicateur | Usage |
|---|---|---|
| Performance du modèle | AUC ROC, AUC PR, accuracy, précision/rappel sur « indisponible », matrice de confusion | valider le modèle, arbitrer entre candidats |
| Décision | probabilité de disponibilité par borne, classe prédite, niveau de risque | information du conducteur et de l'exploitant |
| Exploitation | taux d'utilisation, taux de disponibilité moyen, minutes de panne, sessions, énergie, revenu | pilotage quotidien |
| Confiance | taux de succès des contrôles qualité, écart de réconciliation batch/speed, fraîcheur du flux | garantir que la décision repose sur des données saines |

Les KPI d'exploitation et de confiance sont exposés dans Superset (analyse) et Grafana
(temps réel) ; les indicateurs de performance du modèle sont exposés dans Superset et
dans MLflow.

## 3. Sources de données et volumétrie

### 3.1 Le jeu de données

Le jeu de données est **synthétique mais calibré** : il reproduit les ordres de grandeur,
les rythmes et les défauts d'un opérateur réel, ce qui permet une démonstration
reproductible sans donnée confidentielle. Il est produit par
`data-generator/generate_history.py` et régénéré automatiquement par le bootstrap s'il a
plus de douze heures.

| Fichier | Contenu | Volume |
|---|---|---|
| `sessions_history.csv` | sessions de recharge terminées (début, fin, énergie, coût, statut, `subscriber_key`) | 675 646 lignes brutes, **673 626 valides**, 90 Mo |
| `fault_intervals.csv` | intervalles de panne par borne | 246 |
| `stations.csv` | stations (ville, type, coordonnées) | 100 |
| `charge_points.csv` | points de charge (puissance, connecteur, tarif) | 400 |
| `tariffs.csv` | grilles tarifaires | 4 |
| `holidays.csv` | jours fériés français | 5 ans |
| `replay_events.jsonl` | événements des 3 dernières heures pour la réconciliation | 500 |
| `seed/subscribers.csv` | abonnés (seed de `ops.subscribers`) | 25 000 |

Période couverte : **540 jours** (23 juin 2025 → 15 décembre 2026).

### 3.2 Volumétrie et justification de la distribution

- 673 626 sessions × ~13 colonnes ≈ 8,7 millions de valeurs métier.
- 400 bornes × 48 créneaux/jour × 540 jours ≈ 10,4 millions d'observations potentielles
  pour la seule grille d'occupation.
- Flux temps réel : ~1 200 événements de statut par heure et ~120 sessions par heure,
  soit ~11,8 millions d'événements sur 18 mois.
- Table de faits agrégée : 673 626 lignes ; cube analytique : quelques milliers de lignes
  mais calculé sur 673 626 lignes sources avec cinq axes et `GROUPING SETS`.

Ce volume dépasse ce qu'un tableur traite confortablement et justifie un moteur
distribué : les agrégations du cube, la construction des features ML (fenêtres 2 h / 24 h /
7 j par borne) et la déduplication des événements sont des opérations de type *scan* +
*shuffle*, que Spark parallélise naturellement par partition. En local, le parallélisme
est limité (`local[4]`) mais l'architecture (partitionnement, Delta, traitements séparés)
est celle d'un cluster.

### 3.3 Sources et modes d'accès

| Source | Mode | Fréquence | Accès |
|---|---|---|---|
| Exports de sessions | batch | quotidien | dépôt fichier, ingestion Spark |
| Référentiels (CSV) | batch | quotidien (snapshot) | dépôt fichier |
| Statut des bornes (OCPP) | flux | 15 min + changement d'état | Kafka `ev.charger_status` |
| Événements de session | flux | par session | Kafka `ev.session_events` |
| Bornes, tarifs, maintenance | CDC | à chaque écriture | Debezium → Kafka `ops.public.*` |
| Abonnés | base opérationnelle | — | **non ingéré** (minimisation) |

## 4. Architecture : Lambda plutôt que Kappa

### 4.1 Vue d'ensemble

![Architecture](figures/architecture.png)

La plateforme est déployée par un `docker-compose` unique de onze services :

| Service | Rôle | Image |
|---|---|---|
| `postgres` | bases `ops`, `serving`, `governance`, `airflow`, `superset`, `mlflow` | `postgres:16-alpine` |
| `minio` | lakehouse S3 (`lakehouse`, `mlflow`) | `bitnamilegacy/minio` |
| `kafka` | bus d'événements, mode KRaft | `apache/kafka:3.8.0` |
| `kafka-connect` | connecteur Debezium PostgreSQL | `debezium/connect:2.5.4.Final` |
| `mlflow` | tracking, registre, artefacts S3 | image `voltpredict/stack` |
| `airflow` | orchestration (LocalExecutor) | image `voltpredict/stack` |
| `bootstrap` | initialisation one-shot | image `voltpredict/stack` |
| `streaming` | Spark Structured Streaming | image `voltpredict/stack` |
| `simulator` | simulateur OCPP + sessions | image `voltpredict/stack` |
| `superset` | BI batch | `apache/superset:3.1.3` |
| `grafana` | monitoring temps réel | `grafana/grafana:11.1.0` |

Une **image unique** `voltpredict/stack` (Airflow + JRE 17 + venv `pyspark`, `delta-spark`,
`great-expectations`, `mlflow`, connecteurs) est partagée par cinq services : elle garantit
que le code exécuté en batch, en streaming et en scoring utilise exactement les mêmes
versions de bibliothèques.

### 4.2 Arbitrage Lambda / Kappa

| Critère | Lambda (retenu) | Kappa |
|---|---|---|
| Historique 18 mois | rejeu batch depuis les CSV, reproductible | rétention Kafka de 18 mois ou rejeu ad hoc |
| Features ML (fenêtres 2 h/24 h/7 j) | Spark SQL batch, lisible | état keyed par borne, fenêtres glissantes coûteuses |
| Latence | temps réel par le chemin speed | identique |
| Reprise sur incident | relance du DAG (idempotent) | repositionnement d'offset |
| Contre-vérification | **réconciliation batch vs speed sur 3 h** | aucune mesure indépendante |
| Coût local | deux chemins, un seul langage | un seul chemin, état distribué permanent |

**Décision : Lambda.** L'argument décisif n'est pas la performance mais la **confiance** :
Lambda produit deux mesures indépendantes de la même réalité sur les trois dernières
heures, donc un écart publiable et un statut de qualité. En Kappa, un défaut silencieux
du seul chemin de calcul n'est détectable que par des tests, pas par comparaison. Le
surcoût est contenu : le chemin speed ne calcule qu'un agrégat minute, le batch calcule
le modèle en étoile, le cube et les features.

Kappa aurait en revanche été préférable si l'historique initial n'existait pas (tout
arriverait par le flux) ou si la latence cible était de quelques secondes : ce n'est pas
le cas ici, l'horizon de décision est de trente minutes.

### 4.3 Flux entre les couches

![Flux Lambda](figures/flux_lambda.png)

Le batch et le speed partagent le même lakehouse mais écrivent dans des tables
différentes, sauf sur les dimensions (mises à jour par `MERGE`) et sur les agrégats
temps réel. La réconciliation compare `gold.fact_sessions` (batch) et
`gold.realtime_kpi_minute` (speed) sur une fenêtre de trois heures.

## 5. Ingestion : batch, flux et CDC

### 5.1 Ingestion batch

`jobs/batch/ingest_to_bronze.py` lit les six exports CSV et les écrit en Delta dans
`bronze/` **sans aucune transformation métier** : les colonnes restent en texte et trois
colonnes techniques sont ajoutées (`_ingested_at`, `_source_file`, `_batch_id`). Chaque
fichier produit une table distincte (`sessions_batch_raw`, `faults_batch_raw`,
`stations_batch_raw`, `charge_points_batch_raw`, `tariffs_batch_raw`,
`holidays_batch_raw`).

Le choix du texte en Bronze est délibéré : il permet de rejouer le typage sans revenir à
la source, de conserver les valeurs fautives pour la quarantaine et de rendre l'ingestion
insensible à un changement de format amont.

L'idempotence est assurée par `_batch_id` : relancer la tâche ne duplique pas les lignes,
ce qui rend le DAG rejouable sans intervention manuelle.

### 5.2 Flux temps réel

Deux familles de topics :

| Topic | Producteur | Contenu | Partitions |
|---|---|---|---|
| `ev.charger_status` | simulateur OCPP | `event_id`, `charge_point_id`, `status`, `power_kw`, `event_ts` | 3 |
| `ev.session_events` | simulateur OCPP | `event_id`, `session_id`, `charge_point_id`, `event_type`, `energy_kwh`, `event_ts` | 3 |
| `ops.public.charge_points` | Debezium | ligne + `__op`, `__source_ts_ms`, `__source_lsn`, `__deleted` | 3 |
| `ops.public.tariffs` | Debezium | idem | 3 |
| `ops.public.maintenance_orders` | Debezium | idem | 3 |

Le simulateur (`data-generator/simulator.py`) fonctionne en temps accéléré (facteur 60)
et rejoue d'abord les événements des trois dernières heures (`replay_events.jsonl`), ce
qui garantit que la fenêtre de réconciliation contient des données dès le premier run.

### 5.3 CDC Debezium

Le connecteur (`debezium/connector_postgres.json`) utilise le plugin `pgoutput` avec un
snapshot initial des 400 bornes. Quatre transformations sont appliquées côté connecteur :

1. `unwrap` : extrait la ligne du wrapper Debezium (`before` / `after`) ;
2. extraction de `__op` (`c` / `u` / `d` / `r`) ;
3. extraction de `__source_ts_ms` (horodatage de la transaction) et `__source_lsn` ;
4. `__deleted` (booléen) pour les suppressions logiques.

Côté Spark, le topic CDC est consommé tel quel dans `bronze/cdc_raw`, puis transformé en
Silver par `MERGE` sur la clé primaire, en conservant la version la plus récente par
`__source_lsn`. Ce dispositif permet à une modification de borne (changement de
puissance, mise hors service) d'être visible dans le lakehouse en quelques secondes,
sans rechargement complet du référentiel.

### 5.4 Traitement streaming

`jobs/streaming/stream_pipeline.py` exécute quatre requêtes dans une seule application
Spark :

1. Kafka `ev.*` → `bronze/events_raw` (append, checkpoint Delta sur S3).
2. Kafka `ops.*` → `bronze/cdc_raw` (append, checkpoint).
3. `bronze/events_raw` → Silver (`charger_status_events`, `session_events`) avec
   déduplication par `event_id` et quarantaine des événements invalides, plus un agrégat
   minute dans `gold/realtime_kpi_minute` et un upsert dans `serving.realtime_kpi_minute`.
4. `bronze/cdc_raw` → dimensions Silver (`MERGE`) et upsert PostgreSQL
   (`serving.realtime_charger_status`, `serving.maintenance_orders`).

Garanties : *exactly-once* sur le lakehouse (checkpoint + idempotence Delta),
*at-least-once* sur PostgreSQL mais **upsert par clé** (donc convergence), métriques
d'exécution dans `serving.pipeline_health` (lignes lues, latence, erreurs).

## 6. Lakehouse médaillon

### 6.1 Organisation physique

```
s3a://lakehouse/
├── bronze/   events_raw · cdc_raw · sessions_batch_raw · faults_batch_raw
│             stations_batch_raw · charge_points_batch_raw · tariffs_batch_raw · holidays_batch_raw
├── silver/   sessions_history · fault_intervals · dim_stations · dim_charge_points
│             dim_tariffs · holidays · maintenance_orders · charger_status_events
│             session_events · quarantine_*
├── gold/     fact_sessions · dim_charge_point · kpi_station_daily · station_hourly_usage
│             cube_usage · ml_availability_dataset · predictions_latest
│             realtime_kpi_minute · charger_status_current · reconciliation_hourly
└── _checkpoints/   checkpoints Structured Streaming
```

### 6.2 Rôle de chaque couche

| Couche | Contrat | Contenu |
|---|---|---|
| **Bronze** | copie fidèle, append-only, jamais corrigée | données brutes + métadonnées d'ingestion |
| **Silver** | une ligne = un objet métier valide, dédupliqué, typé | sessions nettoyées, dimensions, événements, quarantaine |
| **Gold** | données prêtes à consommer, agrégées, modélisées | fait, dimensions, KPI, cube, dataset ML, prédictions |

**Silver — nettoyage des sessions.** Le job `build_silver.py` :

- caste les colonnes (timestamps, numériques, booléens) et normalise les libellés ;
- rejette vers `silver/quarantine_sessions_history` les lignes invalides : `session_id`
  absent ou dupliqué, `charge_point_id` ne respectant pas `^CP-\d{4}$`, `end_ts` antérieur
  à `start_ts`, énergie négative ou nulle, durée aberrante ;
- calcule les colonnes dérivées (durée en minutes, énergie, revenu, créneau de début,
  créneau de fin) ;
- conserve `subscriber_key` (pseudonyme) et **jamais** d'identité.

Sur les 675 646 lignes brutes, **2 020 lignes sont rejetées** (0,3 %), ce qui laisse
673 626 sessions valides. Ce taux volontairement faible mais non nul permet de vérifier
que la quarantaine fonctionne réellement.

**Silver — dimensions.** `dim_stations`, `dim_charge_points`, `dim_tariffs` et
`maintenance_orders` sont écrites en `MERGE` sur leur clé : une mise à jour CDC écrase la
version précédente, une nouvelle borne est insérée, une suppression positionne un
indicateur. C'est ce `MERGE` qui rend le batch et le streaming compatibles sur les mêmes
tables.

### 6.3 Delta Lake : pourquoi

| Besoin | Apport de Delta |
|---|---|
| Idempotence | `MERGE`, `replaceWhere`, transactions ACID |
| Audit / rejeu | *time travel* (`VERSION AS OF`, `TIMESTAMP AS OF`) |
| Évolution de schéma | `mergeSchema` contrôlé, colonnes ajoutées sans réécriture |
| Performance | compaction (`OPTIMIZE`), statistiques de fichiers, partitionnement |
| Streaming | source et cible de Structured Streaming avec checkpoints transactionnels |

Le format Parquet seul n'offre ni transaction multi-fichiers ni `MERGE` : sur un
lakehouse alimenté simultanément par un batch et un flux, Delta n'est pas un confort mais
une nécessité.

## 7. Qualité des données

### 7.1 Dispositif

Great Expectations 0.18 est exécuté en mode **SparkDF** sur les tables Delta, via
`jobs/quality/run_gx.py` et le fichier déclaratif `jobs/quality/expectations/suites.yml`
(**14 suites**). Les contrôles sont exécutés deux fois dans le DAG : à l'entrée de Silver
(`gx_silver`) et sur Gold après le scoring (`gx_gold`).

Chaque suite déclare :

- `layer` et `key` (table ciblée), `critical` (échec bloquant ou non) ;
- `allow_empty` (une table temps réel vide au premier run n'est pas une anomalie) ;
- une liste d'attentes typées avec leurs paramètres.

### 7.2 Couverture

| Table | Exemples d'attentes |
|---|---|
| `silver.sessions_history` | 400 000–900 000 lignes, `session_id` non nul et unique, `charge_point_id` conforme à `^CP-\d{4}$`, `energy_kwh` > 0, `end_ts` > `start_ts`, statut dans un ensemble fini |
| `silver.fault_intervals` | bornes connues, `end_ts` ≥ `start_ts`, pas de doublon d'intervalle |
| `silver.dim_charge_points` | clé unique, puissance dans une plage physique (3,7–350 kW), connecteur dans un ensemble |
| `silver.charger_status_events` | `event_id` unique, statut dans `{AVAILABLE, CHARGING, FAULTED, MAINTENANCE, OFFLINE}` |
| `gold.fact_sessions` | cohérence durée/énergie, revenu positif, clé étrangère vers la dimension |
| `gold.kpi_station_daily` | taux d'utilisation et de disponibilité dans [0, 1] |
| `gold.ml_availability_dataset` | cible dans {0, 1}, pas de valeur nulle sur les features clés, distribution de la cible non dégénérée |
| `gold.predictions_latest` | probabilité dans [0, 1], 400 lignes, pas de doublon de borne |

### 7.3 Exploitation

- Les résultats sont écrits dans `serving.quality_results` (une ligne par suite) et dans
  `docs/quality/quality_report.json` (détail par attente).
- Une suite `critical: true` en échec provoque la sortie en code 1 du job, donc l'échec de
  la tâche Airflow : le pipeline s'arrête avant de publier des données douteuses.
- Les suites non critiques (temps réel) sont tracées mais ne bloquent pas.
- Les résultats sont affichés dans Superset (« Contrôles Great Expectations ») et dans
  Grafana (« taux de succès GX »).

Le détail chiffré du dernier run est fourni en annexe (`docs/quality/quality_report.json`).

## 8. Analytique : modèle en étoile et cube Spark SQL

### 8.1 Modèle en étoile

- **`gold.dim_charge_point`** — dimension dénormalisée : borne, station, ville, type de
  station, puissance, type de connecteur, tarif, coordonnées. Dénormalisation assumée :
  les requêtes analytiques ne font plus de jointure en cascade.
- **`gold.fact_sessions`** — une ligne par session terminée : clés (borne, date, créneau),
  mesures (durée, énergie, revenu, indicateur de session longue), `subscriber_key`
  pseudonymisé, statut.
- **`gold.station_hourly_usage`** — occupation par station et par heure : sessions,
  énergie, revenu, minutes occupées, taux d'occupation.
- **`gold.kpi_station_daily`** — sessions, énergie, revenu, minutes occupées et de panne,
  taux d'utilisation et taux de disponibilité estimé par station et par jour.

### 8.2 Cube analytique

`gold.cube_usage` est calculé en **Spark SQL** avec `GROUPING SETS` sur cinq axes :
ville, station, classe de puissance (normale / rapide), tranche horaire (nuit, matin,
après-midi, soir) et type de jour (semaine / week-end / férié). Une ligne agrégée porte
le nombre de sessions, la durée moyenne, l'énergie, le revenu et le nombre de bornes
distinctes.

L'intérêt du cube est de servir plusieurs questions avec une seule table :

| Question métier | Axes utilisés |
|---|---|
| Quelles villes concentrent l'activité ? | ville |
| Quelles tranches horaires rapportent le plus ? | tranche horaire |
| Les bornes rapides sont-elles plus rentables ? | classe de puissance |
| Le week-end change-t-il les usages ? | type de jour |

Les `NULL` produits par `GROUPING SETS` sont conservés tels quels (totaux partiels) et
filtrés côté requête BI, ce qui évite de matérialiser plusieurs tables d'agrégats.

### 8.3 KPI et disponibilité observée

Le taux de disponibilité est calculé comme le complémentaire du taux d'occupation et des
pannes rapportés à la plage d'ouverture :

```
disponibilité = 1 - (minutes_occupées + minutes_de_panne) / minutes_ouverture
utilisation   = minutes_occupées / minutes_ouverture
```

Cette définition est explicite et auditable ; elle est contrôlée par Great Expectations
(valeurs dans [0, 1]) et affichée dans Superset.

## 9. Machine learning

### 9.1 Feature engineering

`jobs/ml/features.py` construit la grille (borne × créneau de 30 min) sur
`ML_TRAIN_DAYS = 150` jours et les heures d'ouverture, puis calcule 27 features en
respectant une règle stricte : **aucune information postérieure à l'instant t**.

| Famille | Features |
|---|---|
| Temporelles cycliques | `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos`, `is_weekend`, `is_holiday` |
| Borne et station | `power_kw`, `connector_type`, `station_type`, `city`, `station_nb_points`, `price_per_kwh`, `time_band` |
| Occupation instantanée | `occupied_now`, `station_occupied_count`, `station_occupancy_rate` |
| Historique d'usage | `station_sessions_24h`, `sessions_last_2h`, `sessions_last_24h`, `sessions_last_7d`, `energy_last_24h` |
| Comportement de la borne | `point_avg_duration_min`, `point_avg_energy_kwh`, `point_long_session_share` |
| Incidents | `faulted_now`, `minutes_to_next_slot` |

L'échantillonnage est **déterministe** :
`pmod(xxhash64(cp_id, slot_idx), 100) < ML_SAMPLE_PCT` (14 %), ce qui produit un jeu
d'environ 300 000 lignes, stable d'un run à l'autre et suffisant pour un entraînement
léger (objectif : moins d'une minute sur Docker local).

### 9.2 Modèles et protocole

Deux candidats volontairement simples :

1. **Régression logistique** régularisée L2 (`maxIter=60`, `regParam=0.05`) après
   `StringIndexer` + `OneHotEncoder` des variables catégorielles et `VectorAssembler` :
   baseline interprétable, rapide, robuste.
2. **GBTClassifier** (`maxIter=30`, `maxDepth=5`) : capture les non-linéarités
   (interaction heure × occupation) sans coût d'entraînement excessif.

Découpage **temporel** (jamais aléatoire) : les créneaux sont triés, puis coupés aux
quantiles 70 % / 85 % / 100 % — entraînement sur le passé, validation pour le choix du
modèle, test pour le rapport final. Un découpage aléatoire aurait laissé fuiter de
l'information entre créneaux voisins.

Le modèle est sélectionné sur l'**AUC ROC de validation**, puis évalué sur le test :
AUC ROC, AUC PR, accuracy, précision/rappel sur la classe « indisponible », matrice de
confusion, courbe ROC, importance des features.

### 9.3 Résultats

> Section renseignée automatiquement à partir du run réel (`docs/figures/ml_metrics.json`).

| Modèle | AUC ROC (validation) | AUC ROC (test) | AUC PR (test) | Accuracy | Précision (indispo.) | Rappel (indispo.) | F1 (indispo.) |
|---|---|---|---|---|---|---|---|
| Régression logistique | 0,844 | 0,846 | 0,949 | 0,884 | 0,703 | 0,624 | 0,661 |
| GBTClassifier | **0,866** | **0,867** | **0,956** | **0,893** | **0,739** | **0,639** | **0,686** |

**Modèle champion** : GBTClassifier, version 1 du registre, alias `champion`.

![Courbe ROC](figures/ml_roc_curve.png)

![Matrice de confusion](figures/ml_confusion_matrix.png)

![Importance des features](figures/ml_feature_importance.png)

**Lecture des résultats.**

- L'AUC ROC de test (0,867) est **égale à celle de validation** (0,866) : le modèle ne
  surapprend pas, et le découpage temporel ne produit pas de dégradation brutale.
- Le GBT apporte **+2,2 points d'AUC** et **+2,5 points de précision** sur la classe
  « indisponible » par rapport à la régression logistique, pour un temps
  d'entraînement de 14 s : le compromis est favorable.
- La matrice de confusion (validation) se lit : 5 437 vrais négatifs, 3 109 faux
  positifs, 1 886 faux négatifs, 33 978 vrais positifs. Le modèle **rate environ 36 %**
  **des indisponibilités** : c'est le point faible assumé, cohérent avec un problème
  déséquilibré (80 % de disponibilité) et un horizon de 30 minutes.
- Les features les plus contributives sont **`point_avg_duration_min`** (profil
  historique de la borne), **`station_sessions_24h`**, **`station_type`** et
  **`station_occupancy_rate`** : le modèle s'appuie surtout sur le comportement passé
  de la borne et la charge de la station, pas sur l'heure. Cela signifie qu'il apprend
  une **signature par borne** — utile pour un parc fixe, mais à surveiller lors de
  l'ajout de nouvelles bornes (peu d'historique → retour au profil global).
- `minutes_to_next_slot` est constant (30 min) et donc sans pouvoir discriminant : il
  documente l'horizon mais ne contribue pas. Il sera supprimé ou remplacé par un
  horizon variable dans une version ultérieure.
- Les erreurs se concentrent sur les transitions rapides (fin de session imminente),
  difficilement prévisibles sans information sur le véhicule en charge.

### 9.4 Du modèle à la décision

`jobs/ml/score.py` recharge le champion depuis le registre MLflow (par alias, jamais par
chemin de fichier), reconstruit les features du créneau suivant et publie :

- `gold.predictions_latest` (Delta) ;
- `serving.predictions_latest` (PostgreSQL : probabilité, classe, niveau de risque,
  horodatage cible).

Le score est une **aide à la décision** : il n'entraîne aucun refus automatisé et n'est
pas opposable à un conducteur (voir §12).

## 10. Orchestration et MLOps

### 10.1 DAG quotidien

`airflow/dags/voltpredict_daily.py` — 02:00 Europe/Paris, `catchup=False`, `retries=1` :

```
ingest_to_bronze → build_silver → gx_silver → build_gold
  → build_features → train → score → gx_gold
  → reconcile → export_serving → build_catalog
```

Deux choix d'ordonnancement méritent d'être justifiés :

- `gx_gold` est placé **après** `train` et `score` : le dataset ML et les prédictions font
  partie des tables Gold contrôlées ; les contrôler avant leur création faisait échouer
  le premier run.
- `reconcile` est placé **après** `score` mais **avant** `export_serving`, pour que la
  table `serving.reconciliation` soit exportée en même temps que les autres.

Chaque tâche est un `BashOperator` qui appelle un script Python autonome
(`/opt/venv-jobs/bin/python /opt/voltpredict/jobs/...`) : les jobs sont donc exécutables
hors Airflow, ce qui facilite le débogage et les tests.

### 10.2 Watchdog et fraîcheur

Un second DAG, `voltpredict_streaming_watchdog` (toutes les 5 minutes), exécute
`jobs/monitoring/check_freshness.py` : il compare l'horodatage du dernier événement reçu
à l'heure courante et échoue si le flux est plus vieux que le seuil, ce qui rend visible
dans Airflow un arrêt du simulateur ou du streaming — sans quoi les dashboards temps réel
se figeraient silencieusement.

### 10.3 MLflow

- Expérience `voltpredict_availability`, un run par candidat.
- Journalisation : paramètres (`maxIter`, `regParam`, `maxDepth`, `seed`, fractions),
  métriques (AUC ROC/PR, accuracy, précision, rappel, F1, taille des jeux), artefacts
  (courbe ROC, matrice de confusion, importance des features, `metrics.json`), modèle
  Spark sérialisé.
- **Registre** : modèle `voltpredict_availability`, version promue par l'alias
  `champion`. Le scoring résout l'alias, ce qui découple le déploiement du numéro de
  version.
- Backend : PostgreSQL (`mlflow`) ; artefacts : MinIO (`s3://mlflow/`) via `--serve-artifacts`.

### 10.4 Bootstrap

`bootstrap/bootstrap.py` orchestre le premier démarrage : attente des services, création
des buckets, génération des données si nécessaire, seed de `ops`, création des topics,
enregistrement du connecteur Debezium, déclenchement du DAG par l'API REST Airflow et
attente de la fin. Le service `streaming`, `simulator`, `superset` et `grafana` déclarent
`depends_on: bootstrap: service_completed_successfully` : ils ne démarrent que lorsque
les données existent.

## 11. Restitution : Superset et Grafana

Deux outils, deux usages — c'est un choix, pas un doublon :

| Critère | Superset | Grafana |
|---|---|---|
| Données | batch (18 mois, agrégats) | temps réel (minutes) |
| Latence attendue | seconde à la demande | rafraîchissement 30 s |
| Public | métier, data, direction | exploitation, astreinte |
| Requêtes | SQL analytique, jointures, filtres | séries temporelles, seuils |
| Ce qu'on y cherche | tendances, classements, performance du modèle | état courant, alerte, santé du pipeline |

### 11.1 Superset

Provisionné **par code** (`superset/init_superset.py`) : 9 datasets, métriques SQL
(`Sessions`, `Énergie (kWh)`, `Revenu (EUR)`, `Taux d'utilisation moyen`,
`Probabilité moyenne de disponibilité`, …), 20 graphiques et 2 dashboards.

1. **Pilotage du réseau** : 4 cartes KPI, sessions par ville, revenu par tranche horaire,
   énergie par classe de puissance, évolution quotidienne des sessions et de la
   disponibilité, heures les plus chargées, occupation par type de jour, top 10 stations,
   répartition du risque, bornes les plus à risque.
2. **Modèles, qualité et gouvernance** : performances MLflow, derniers runs,
   réconciliation Lambda, contrôles Great Expectations, catalogue, registre RGPD.

Le provisionnement est idempotent : les datasets, métriques et graphiques sont mis à jour
par nom, les dashboards reconstruits avec une mise en page `position_json` version 2.
Les erreurs sont isolées graphique par graphique pour ne jamais empêcher le démarrage du
serveur.

L'accès aux données se fait par l'utilisateur `superset_ro` (lecture seule sur `serving`
et `governance`).

### 11.2 Grafana

Deux dashboards JSON versionnés, provisionnés au démarrage :

1. **Temps réel** (`vp-realtime`) : compteurs disponibles / en charge / en panne / suivies,
   énergie et sessions par quart d'heure, flux d'événements, énergie cumulée, répartition
   des statuts, bornes à risque, dernier état de chaque borne.
2. **Santé du pipeline** (`vp-health`) : fraîcheur du flux, disponibilité, taux de succès
   Great Expectations, heures réconciliées, sessions, runs de modèle, latence des jobs,
   volumes, résultats de contrôle, journal du pipeline.

L'accès se fait par `grafana_ro` (lecture seule).

### 11.3 Ce que les dashboards démontrent

- Le batch alimente des agrégats stables et interrogeables (Superset).
- Le temps réel alimente des compteurs qui bougent (Grafana).
- Les deux s'appuient sur le même modèle de données, donc les chiffres se comparent —
  c'est précisément ce que fait la réconciliation.

## 12. Gouvernance et conformité RGPD

### 12.1 Catalogue et lignage

`governance/catalog.yml` décrit ~40 objets (tables Delta et tables PostgreSQL) avec
couche, format, propriétaire, classification, rétention et description métier.
`jobs/governance/build_catalog.py` complète ces métadonnées déclarées par des mesures
(`DESCRIBE DETAIL`, `COUNT(*)`, statistiques PostgreSQL) et publie
`governance.catalog_tables`, `governance.catalog_columns` et `governance.lineage`
(≈ 52 arêtes), puis régénère `docs/CATALOG.md`.

Conséquence pratique : la question « d'où vient ce chiffre affiché dans Superset ? » a
une réponse traçable de bout en bout (fichier → Bronze → Silver → Gold → serving).

### 12.2 Données personnelles

Le seul identifiant de personne physique est la **clé abonné**, pseudonymisée en
`subscriber_key = sha256(salt ‖ subscriber_id)[:16]` avant toute écriture dans le
lakehouse. Nom, e-mail, téléphone et plaque restent dans `ops.subscribers`, qui n'est
jamais ingéré.

| Traitement | Finalité | Base légale | Rétention |
|---|---|---|---|
| RGPD-01 Sessions et facturation | facturer, historiser | contrat (6.1.b) | 36 mois |
| RGPD-02 Supervision temps réel | exploiter, maintenir | intérêt légitime (6.1.f) | 90 jours |
| RGPD-03 Analytique et prédiction | KPI, modèle de disponibilité | intérêt légitime (6.1.f) | 36 / 12 mois |
| RGPD-04 Relation abonné | contact, droits | contrat + obligations | 36 mois |
| RGPD-05 Journalisation | sécurité, fiabilité | intérêt légitime (6.1.f) | 12 mois |

### 12.3 Décision automatisée (art. 22)

Le score de disponibilité **n'entraîne aucune décision individuelle automatisée** : il
informe l'exploitant (réallocation, maintenance) et, à terme, le conducteur. Aucun accès
à la recharge n'est refusé sur la base du score. Cette position est documentée dans
`governance.rgpd_register` et `docs/GOUVERNANCE_RGPD.md`, avec les mesures
correspondantes (information, contestation, intervention humaine).

### 12.4 Sécurité et moindre privilège

`superset_ro` et `grafana_ro` ne disposent que de `USAGE` sur les schémas `serving` et
`governance` et de `SELECT` sur les tables ; aucun accès à `ops`. Le lakehouse n'est
accessible qu'aux jobs Spark. Les secrets sont externalisés (`.env`, `.env.example`
versionné sans valeur sensible).

## 13. Limites, coûts et perspectives

### 13.1 Limites assumées

| Limite | Conséquence | Atténuation |
|---|---|---|
| Données synthétiques | les ordres de grandeur sont réalistes, pas les corrélations fines | générateur paramétrable, structure identique à un flux OCPP |
| Broker unique, `local[4]` | pas de tolérance de panne réelle, distribution simulée | architecture (partitions, Delta, jobs séparés) transposable |
| Horizon unique (30 min) | ne répond pas à « dans 1 h ? » | features et pipeline réutilisables pour 15/60 min |
| Scoring batch (15 min) | pas d'inférence à la seconde | suffisant pour un horizon de 30 min ; API en ligne possible |
| Réconciliation non corrective | détecte l'écart, ne le corrige pas | statut publié et visible, arbitrage humain |
| Purge de rétention non planifiée | rétention documentée mais non appliquée automatiquement | politique publiée, partitions datées, tâche à ajouter |
| Salt de pseudonymisation en variable d'environnement | rotation et coffre absents | KMS en production |

### 13.2 Coût d'exploitation local

Onze conteneurs, ~15 Go de RAM cumulés au maximum (limites déclarées), ~12 Go de disque
(image, volumes). Un run complet du DAG (ingestion → catalogue) dure quelques minutes
sur un poste de développement ; l'entraînement est volontairement inférieur à une minute.

### 13.3 Perspectives

1. **Horizons multiples** (15/30/60 min) avec un modèle par horizon ou une cible
   multi-classe.
2. **API d'inférence** (FastAPI + modèle MLflow servi) pour une prédiction à la demande
   par borne, et rafraîchissement toutes les 5 minutes.
3. **Détection de dérive** : comparaison de la distribution des features et de l'AUC dans
   le temps, alerte automatique.
4. **Maintenance prédictive** : exploiter `fault_intervals` pour prédire la panne et non
   seulement l'occupation.
5. **Purge de rétention planifiée** dans le DAG, avec journalisation.
6. **Passage à l'échelle** : Kafka à 3 brokers, Spark sur cluster, registre de schémas
   (Schema Registry), contrôle d'accès au lakehouse (Ranger / Lake Formation).

## 14. Conclusion

VoltPredict démontre une chaîne décisionnelle complète sur un problème concret :
anticiper la disponibilité d'une borne de recharge. La plateforme couvre les six
exigences du cahier des charges — ingestion batch, flux et CDC, lakehouse médaillon
Delta, contrôle qualité à l'entrée de Silver, cube analytique Spark SQL, modèle MLlib
avec feature engineering, orchestration Airflow et MLflow, restitution Superset et
Grafana, catalogue et conformité RGPD — et justifie ses choix structurants :
**architecture Lambda** pour la fiabilité par contre-vérification, **Delta Lake** pour
l'idempotence et l'audit, **modèles légers** pour rester réentraînables à chaque run.

Le résultat n'est pas seulement un dashboard : c'est un **système de décision** dont
chaque chiffre est traçable jusqu'à sa source, contrôlé, documenté et restitué à deux
publics différents.

## 15. Annexes

### A. Arborescence du dépôt

```
voltpredict/
├── docker-compose.yml · docker/Dockerfile · requirements-jobs.txt
├── config/settings.py
├── postgres/init/01..04_*.sql
├── data-generator/{generate_history,seed_ops_db,simulator}.py
├── bootstrap/bootstrap.py
├── jobs/batch/{ingest_to_bronze,build_silver,build_gold,reconcile,export_serving}.py
├── jobs/ml/{features,build_features,train,score}.py
├── jobs/streaming/stream_pipeline.py
├── jobs/quality/{run_gx.py,expectations/suites.yml}
├── jobs/governance/build_catalog.py
├── jobs/monitoring/check_freshness.py
├── airflow/dags/{voltpredict_daily,voltpredict_streaming_watchdog}.py
├── superset/{superset_config.py,init_superset.py}
├── grafana/{provisioning,dashboards}
├── debezium/connector_postgres.json
├── governance/{catalog.yml,rgpd.yml}
├── data/batch/…
└── docs/{FICHE_PROPOSITION,ARCHITECTURE,RAPPORT_TECHNIQUE,SOUTENANCE,
         FICHE_CONTRIBUTION,GOUVERNANCE_RGPD,DEMO,CATALOG}.md
```

### B. Commandes de reproduction

```bash
docker compose build
docker compose up -d postgres minio kafka kafka-connect mlflow airflow
docker compose up bootstrap
docker compose up -d streaming simulator superset grafana
```

### C. Tables PostgreSQL `serving`

| Table | Producteur | Consommateur |
|---|---|---|
| `cube_usage` | `export_serving` | Superset |
| `kpi_station_daily` | `export_serving` | Superset |
| `station_hourly_usage` | `export_serving` | Superset |
| `predictions_latest` | `score` | Superset, Grafana |
| `reconciliation` | `reconcile` | Superset, Grafana |
| `model_metrics` | `train` | Superset |
| `quality_results` | `run_gx` | Superset, Grafana |
| `pipeline_health` | streaming, jobs | Grafana |
| `realtime_kpi_minute` | streaming | Grafana |
| `realtime_charger_status` | streaming | Grafana |

### D. Tables PostgreSQL `governance`

`catalog_tables`, `catalog_columns`, `lineage`, `retention_policy`, `access_matrix`,
`rgpd_register` — toutes alimentées par `jobs/governance/build_catalog.py` à partir de
`governance/catalog.yml` et `governance/rgpd.yml`.
