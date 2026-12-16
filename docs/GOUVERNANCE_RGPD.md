# Gouvernance des données et conformité RGPD — VoltPredict

**Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef

Ce document décrit la politique de gouvernance appliquée à la plateforme VoltPredict :
catalogue de métadonnées, lignage, classification, politique de rétention, matrice
d'accès, registre des traitements et analyse d'impact au regard du RGPD. Les déclarations
sont **versionnées dans le dépôt** (`governance/catalog.yml`, `governance/rgpd.yml`) et
**publiées automatiquement** par `jobs/governance/build_catalog.py` dans le schéma
PostgreSQL `governance`, puis restituées dans `docs/CATALOG.md` et dans le dashboard
Superset « Modèles, qualité et gouvernance ».

---

## 1. Principes directeurs

| Principe | Application concrète |
|---|---|
| **Minimisation** (art. 5.1.c) | Seuls les identifiants techniques et une clé abonné pseudonymisée entrent dans le lakehouse ; aucun nom, e-mail, téléphone ou plaque d'immatriculation |
| **Finalité** (art. 5.1.b) | Trois finalités documentées : exploitation du réseau, analytique d'usage, prédiction de disponibilité |
| **Limitation de conservation** (art. 5.1.e) | Rétention déclarée par jeu de données et appliquée par écrasement ou purge de partitions |
| **Intégrité et confidentialité** (art. 5.1.f) | Cloisonnement `ops` / lakehouse / `serving`, comptes de service en lecture seule, pas d'accès direct au lakehouse depuis la BI |
| **Responsabilité** (art. 5.2) | Catalogue, registre, lignage et matrice d'accès versionnés et publiés automatiquement à chaque run |

## 2. Catalogue de métadonnées

### 2.1 Contenu

`governance/catalog.yml` décrit **~40 objets** : les tables Delta du lakehouse (Bronze,
Silver, Gold) et les tables PostgreSQL de restitution (`serving`, `governance`). Pour
chaque objet :

- `table_name`, `layer` (`bronze` / `silver` / `gold` / `serving` / `governance`),
- `format` (`delta` / `postgres`),
- `owner` (rôle responsable parmi A, B, C),
- `classification` (`public`, `interne`, `confidentiel`, `pseudonymise`),
- `retention` (durée et action),
- `description` métier,
- `partitioning` / clé de fusion,
- `row_count` et `size_mb`, mesurés à l'exécution.

### 2.2 Alimentation

`build_catalog.py` :

1. lit `governance/catalog.yml` (déclaratif, revu en revue de code) ;
2. interroge le lakehouse via `DESCRIBE DETAIL` (nombre de fichiers, taille, dernière
   modification) et `COUNT(*)` ;
3. interroge PostgreSQL (`pg_class`, `pg_stat_user_tables`) pour les tables `serving` et
   `governance` ;
4. écrit `governance.catalog_tables` et `governance.catalog_columns` (UPSERT par nom) ;
5. publie `governance.lineage` (arêtes source → cible → processus) ;
6. régénère `docs/CATALOG.md` pour la revue hors ligne.

Le catalogue distingue donc **métadonnées déclarées** (propriétaire, classification,
rétention) et **métadonnées techniques mesurées** (volumes, fraîcheur) : c'est la
combinaison des deux qui rend le catalogue exploitable par un DPO comme par un ingénieur.

### 2.3 Lignage

Le lignage est décrit comme un graphe orienté (≈ 52 arêtes) :

```
sessions_history.csv → bronze.sessions_batch_raw → silver.sessions_history
  → gold.fact_sessions → gold.kpi_station_daily → serving.kpi_station_daily
  → Superset (Pilotage du réseau)

ev.charger_status → bronze.events_raw → silver.charger_status_events
  → gold.realtime_kpi_minute → serving.realtime_charger_status → Grafana
```

Chaque arête porte le nom du processus producteur (`ingest_to_bronze.py`,
`stream_pipeline.py`, `build_gold.py`, …), ce qui permet de répondre à la question
« d'où vient ce chiffre ? » et « qui consomme cette table ? ».

## 3. Classification et matrice d'accès

### 3.1 Niveaux de classification

| Niveau | Définition | Exemples |
|---|---|---|
| `pseudonymise` | donnée rattachable à une personne seulement via `ops.subscribers` | `silver.sessions_history.subscriber_key`, `gold.fact_sessions` |
| `confidentiel` | donnée d'exploitation sensible | `gold.kpi_station_daily`, `serving.reconciliation` |
| `interne` | donnée technique ou agrégée | `bronze.*`, `serving.cube_usage`, `governance.*` |
| `public` | référentiel non sensible | `silver.holidays`, `gold.dim_charge_point` (sans tarif contractuel) |

### 3.2 Matrice d'accès

| Rôle | Périmètre autorisé | Niveau d'accès | Justification |
|---|---|---|---|
| `data_engineer` (rôle A) | Lakehouse Bronze/Silver/Gold, `serving`, `ops` | lecture/écriture | développement et exploitation des pipelines |
| `data_analyst` / métier (rôle B) | `serving.cube_usage`, `kpi_station_daily`, `station_hourly_usage` | lecture via Superset | pilotage, analyse d'usage |
| `data_scientist` (rôle B) | `gold.ml_availability_dataset`, `predictions_latest`, MLflow | lecture/écriture | features, entraînement, scoring |
| `orchestrateur` / gouvernance (rôle C) | Airflow, Superset, Grafana, `governance.*` | administration | orchestration, restitution, conformité |
| `superset_ro` | `serving.*`, `governance.*` | `SELECT` uniquement | BI en lecture seule (moindre privilège) |
| `grafana_ro` | `serving.*`, `governance.*` | `SELECT` uniquement | monitoring temps réel |
| `dpo` / référent RGPD | `governance.rgpd_register`, `catalog_*`, `access_matrix`, `retention_policy` | lecture | tenue du registre, contrôle de conformité |
| Personne concernée | `ops.subscribers` (ses données) | accès, rectification, effacement | droits art. 15–17 |

Mise en œuvre technique (`postgres/init/01_roles_databases.sql`,
`04_grants.sql`) : les rôles `superset_ro` et `grafana_ro` ne possèdent que `USAGE` sur
les schémas `serving` et `governance` et `SELECT` sur les tables ; ils n'ont **aucun**
droit sur `ops`, `airflow`, `superset`, `mlflow`. Le lakehouse n'est accessible qu'aux
jobs Spark (clés MinIO détenues par les conteneurs de traitement).

## 4. Politique de rétention

| Jeu de données | Catégorie | Rétention | Action |
|---|---|---|---|
| `ops.subscribers` | identités des abonnés | 36 mois après la dernière session | purge / anonymisation (`subscriber_key` conservé) |
| `ops.charge_points`, `stations`, `tariffs`, `maintenance_orders` | référentiels et contrats | 5 ans | archivage puis suppression |
| `bronze.*`, `silver.sessions_history`, `gold.fact_sessions` | sessions pseudonymisées | 36 mois (18 mois d'historique + marge) | purge des partitions anciennes |
| `silver.*events*`, `bronze.events_raw`, `bronze.cdc_raw` | événements temps réel | 90 jours | purge de partitions Delta |
| `gold.ml_availability_dataset` | dataset d'entraînement agrégé | 12 mois | écrasement à chaque entraînement |
| `gold.predictions_latest`, `serving.predictions_latest` | prédictions opérationnelles | remplacé à chaque scoring | écrasement complet |
| `serving.pipeline_health`, `quality_results`, `model_metrics`, `reconciliation` | métadonnées techniques | 12 mois | purge mensuelle |
| MLflow (runs, artefacts, registre) | métadonnées de modèles | 12 mois, champion conservé | purge des runs anciens |

Ces règles sont publiées dans `governance.retention_policy` et affichées dans Superset
(dashboard « Modèles, qualité et gouvernance »).

## 5. Registre des traitements (art. 30)

| ID | Traitement | Finalité | Base légale | Personnes | Rétention |
|---|---|---|---|---|---|
| RGPD-01 | Sessions de recharge et facturation | enregistrer les sessions, calculer énergie et coût, facturer | exécution du contrat (6.1.b) | 25 000 abonnés | 36 mois |
| RGPD-02 | Supervision temps réel du réseau | suivre l'état des bornes, déclencher la maintenance | intérêt légitime (6.1.f) | aucune personne identifiée | 90 jours |
| RGPD-03 | Analytique d'usage et prédiction de disponibilité | KPI d'utilisation, modèle de disponibilité à 30 min | intérêt légitime (6.1.f) | abonnés via clé pseudonymisée | 36 / 12 mois |
| RGPD-04 | Relation abonné | identifier, contacter, gérer les droits | contrat + obligations légales | abonnés | 36 mois |
| RGPD-05 | Journalisation et observabilité | fiabilité, traçabilité, sécurité | intérêt légitime (6.1.f) | aucune | 12 mois |

## 6. Analyse des risques et mesures

| Risque | Gravité | Mesures |
|---|---|---|
| Réidentification d'un abonné à partir des sessions | moyenne | pseudonymisation `sha256(salt ‖ id)[:16]`, salt non publié, pas de quasi-identifiant direct (pas de plaque, pas de géolocalisation fine) |
| Accès indu à des données personnelles via la BI | élevée | `superset_ro` / `grafana_ro` en `SELECT`, aucune table nominative dans `serving` |
| Conservation excessive | moyenne | rétention déclarée, écrasement des prédictions, purge de partitions, dataset ML régénéré |
| Décision automatisée non contestable | élevée | le score est une **aide à la décision** ; aucune décision individuelle automatisée ; pas de profilage à effet juridique (art. 22) |
| Fuite du lakehouse | élevée | MinIO non exposé hors du réseau Docker (seule la console d'administration est publiée), clés restreintes, pas de partage public de bucket |
| Modèle opaque | moyenne | MLflow trace paramètres, métriques et jeux de features ; documentation des features et des limites |

## 7. Droits des personnes

- **Information** (art. 13-14) : l'information est délivrée à la souscription (finalité
  analytique et prévisionnelle, base légale, durée, absence de décision automatisée).
- **Accès / rectification / effacement** (art. 15–17) : exercés sur `ops.subscribers` via
  le service client ; la clé `subscriber_key` permet de retrouver l'ensemble des sessions
  pseudonymisées d'une personne pour satisfaire une demande d'accès ou d'effacement.
- **Portabilité** (art. 20) : export des sessions et factures au format CSV.
- **Opposition** (art. 21) : opposition à l'usage analytique possible sans impact sur
  l'accès au service de recharge.
- **Réclamation** : coordonnées du DPO et de la CNIL dans la politique de confidentialité.

## 8. Sécurité

| Mesure | Détail |
|---|---|
| Cloisonnement réseau | trois bases PostgreSQL distinctes (`ops`, `serving`/`governance`, `airflow`/`superset`/`mlflow`) |
| Moindre privilège | comptes de service dédiés, aucun compte partagé entre BI et pipelines |
| Traçabilité | `serving.pipeline_health` journalise chaque exécution ; MLflow journalise chaque run ; le catalogue conserve `last_modified` |
| Intégrité | Delta Lake ACID, time travel, `MERGE` idempotent |
| Disponibilité | `restart: unless-stopped` pour le streaming et le simulateur, watchdog Airflow toutes les 5 min |
| Secrets | variables d'environnement (`.env`, non versionné ; `.env.example` fourni) |

## 9. Limites et pistes d'amélioration

- Le salt de pseudonymisation est aujourd'hui une variable d'environnement : en
  production, il relèverait d'un KMS avec rotation.
- Aucun chiffrement applicatif colonne par colonne : le chiffrement au repos dépend du
  volume Docker (non chiffré en local). En production : chiffrement des volumes et TLS
  entre services.
- La purge de rétention est **documentée et outillée** (politique publiée, partitions
  datées) mais non planifiée automatiquement dans le DAG : une tâche `purge_retention`
  serait la prochaine étape.
- L'analyse d'impact (AIPD) formelle n'est pas requise pour ce périmètre (pas de
  traitement à grande échelle de données sensibles, pas de surveillance systématique),
  mais le registre en tient lieu de base documentaire.
