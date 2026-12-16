# Catalogue de donnees VoltPredict

> Genere automatiquement par `jobs/governance/build_catalog.py` le 16/12/2026 11:59 (source : `governance/catalog.yml`, `governance/rgpd.yml`).

Le catalogue est egalement disponible en SQL dans le schema PostgreSQL `governance` (`catalog_tables`, `catalog_columns`, `lineage_edges`, `retention_policy`, `access_matrix`, `rgpd_register`).

## Vue d'ensemble

| Couche | Table | Format | Lignes | Taille | Derniere mise a jour | Classification |
|---|---|---|---:|---:|---|---|
| bronze | `bronze.sessions_batch_raw` | Delta Lake | 675 646 | 33.0 Mo | n/a | Interne |
| bronze | `bronze.faults_batch_raw` | Delta Lake | 246 | 10 Ko | n/a | Interne |
| bronze | `bronze.stations_batch_raw` | Delta Lake | 100 | 8 Ko | n/a | Interne |
| bronze | `bronze.charge_points_batch_raw` | Delta Lake | 400 | 6 Ko | n/a | Interne |
| bronze | `bronze.tariffs_batch_raw` | Delta Lake | 4 | 3 Ko | n/a | Interne |
| bronze | `bronze.holidays_batch_raw` | Delta Lake | 23 | 2 Ko | n/a | Public |
| bronze | `bronze.events_raw` | Delta Lake | n/a | n/a | n/a | Interne |
| bronze | `bronze.cdc_raw` | Delta Lake | n/a | n/a | n/a | Interne |
| silver | `silver.sessions_history` | Delta Lake | 673 625 | 29.7 Mo | n/a | Donnees personnelles pseudonymisees |
| silver | `silver.fault_intervals` | Delta Lake | 246 | 9 Ko | n/a | Interne |
| silver | `silver.dim_stations` | Delta Lake | 100 | 7 Ko | n/a | Interne |
| silver | `silver.dim_charge_points` | Delta Lake | 400 | 5 Ko | n/a | Interne |
| silver | `silver.dim_tariffs` | Delta Lake | 4 | 2 Ko | n/a | Interne |
| silver | `silver.holidays` | Delta Lake | 23 | 1 Ko | n/a | Public |
| silver | `silver.maintenance_orders` | Delta Lake | n/a | n/a | n/a | Interne |
| silver | `silver.charger_status_events` | Delta Lake | n/a | n/a | n/a | Interne |
| silver | `silver.session_events` | Delta Lake | n/a | n/a | n/a | Donnees personnelles pseudonymisees |
| silver | `silver.quarantine_sessions_history` | Delta Lake | 1 685 | 106 Ko | n/a | Donnees personnelles pseudonymisees |
| silver | `silver.quarantine_charger_status_events` | Delta Lake | n/a | n/a | n/a | Interne |
| silver | `silver.quarantine_session_events` | Delta Lake | n/a | n/a | n/a | Interne |
| gold | `gold.dim_charge_point` | Delta Lake | 400 | 11 Ko | n/a | Interne |
| gold | `gold.fact_sessions` | Delta Lake | 673 625 | 24.1 Mo | n/a | Donnees personnelles pseudonymisees |
| gold | `gold.station_hourly_usage` | Delta Lake | 447 570 | 4.0 Mo | n/a | Interne |
| gold | `gold.kpi_station_daily` | Delta Lake | 53 967 | 1.0 Mo | n/a | Interne |
| gold | `gold.cube_usage` | Delta Lake | 4 213 | 101 Ko | n/a | Interne |
| gold | `gold.ml_availability_dataset` | Delta Lake | 296 832 | 5.0 Mo | n/a | Interne (agrege, sans identifiant abonne) |
| gold | `gold.predictions_latest` | Delta Lake | 398 | 11 Ko | n/a | Interne |
| gold | `gold.reconciliation_hourly` | Delta Lake | 3 | 3 Ko | n/a | Interne |
| gold | `gold.charger_status_current` | Delta Lake | n/a | n/a | n/a | Interne |
| gold | `gold.realtime_kpi_minute` | Delta Lake | n/a | n/a | n/a | Interne |
| serving | `serving.dim_station` | PostgreSQL | 100 | 63 Ko | n/a | Interne |
| serving | `serving.dim_charge_point` | PostgreSQL | 400 | 88 Ko | n/a | Interne |
| serving | `serving.dim_tariff` | PostgreSQL | 4 | 32 Ko | n/a | Interne |
| serving | `serving.cube_usage` | PostgreSQL | 4 213 | 840 Ko | n/a | Interne |
| serving | `serving.kpi_station_daily` | PostgreSQL | 53 967 | 9.7 Mo | n/a | Interne |
| serving | `serving.station_hourly_usage` | PostgreSQL | 447 570 | 73.1 Mo | n/a | Interne |
| serving | `serving.predictions_latest` | PostgreSQL | 398 | 184 Ko | n/a | Interne |
| serving | `serving.model_metrics` | PostgreSQL | 4 | 32 Ko | n/a | Interne |
| serving | `serving.realtime_charger_status` | PostgreSQL | 0 | 16 Ko | n/a | Interne |
| serving | `serving.realtime_kpi_minute` | PostgreSQL | 0 | 8 Ko | n/a | Interne |
| serving | `serving.reconciliation` | PostgreSQL | 3 | 32 Ko | n/a | Interne |
| serving | `serving.quality_results` | PostgreSQL | 10 | 63 Ko | n/a | Interne |
| serving | `serving.pipeline_health` | PostgreSQL | 45 | 63 Ko | n/a | Interne |

## Bronze (donnees brutes)

### `bronze.sessions_batch_raw`

- **Description** : Export brut des sessions de recharge (CSV, 18 mois) - aucune transformation metier
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/sessions_batch_raw`)
- **Volume** : 675646 lignes, 33.0 Mo
- **Classification** : Interne
- **Retention** : P1 - 36 mois
- **Colonnes personnelles** : `subscriber_key`

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `session_id` | string | Identifiant de session (source CRM/OCPP) | Non | Non |
| `charge_point_id` | string |  | Non | Non |
| `subscriber_key` | string | Cle pseudonymisee de l'abonne (sub_xxxx) | Oui | Oui |
| `start_ts` | string | Horodatage de debut (texte brut) | Non | Non |
| `end_ts` | string | Horodatage de fin (texte brut) | Non | Non |
| `duration_min` | string |  | Non | Non |
| `energy_kwh` | string |  | Non | Non |
| `start_soc_pct` | string |  | Non | Non |
| `end_soc_pct` | string |  | Non | Non |
| `tariff_id` | string |  | Non | Non |
| `cost_eur` | string |  | Non | Non |
| `status` | string |  | Non | Non |
| `meter_start_kwh` | string |  | Non | Non |
| `meter_end_kwh` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.faults_batch_raw`

- **Description** : Historique brut des pannes/indisponibilites des bornes
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/faults_batch_raw`)
- **Volume** : 246 lignes, 10 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `fault_id` | string |  | Non | Non |
| `charge_point_id` | string |  | Non | Non |
| `fault_start_ts` | string |  | Non | Non |
| `fault_end_ts` | string |  | Non | Non |
| `fault_type` | string |  | Non | Non |
| `severity` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.stations_batch_raw`

- **Description** : Referentiel brut des 100 stations de recharge
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/stations_batch_raw`)
- **Volume** : 100 lignes, 8 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | string |  | Non | Non |
| `name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `address` | string |  | Non | Non |
| `latitude` | string |  | Non | Non |
| `longitude` | string |  | Non | Non |
| `station_type` | string |  | Non | Non |
| `opening_year` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.charge_points_batch_raw`

- **Description** : Referentiel brut des 400 bornes de recharge
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/charge_points_batch_raw`)
- **Volume** : 400 lignes, 6 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `power_kw` | string |  | Non | Non |
| `connector_type` | string |  | Non | Non |
| `firmware_version` | string |  | Non | Non |
| `status` | string |  | Non | Non |
| `is_active` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.tariffs_batch_raw`

- **Description** : Grille tarifaire brute (par classe de puissance)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/tariffs_batch_raw`)
- **Volume** : 4 lignes, 3 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `tariff_id` | string |  | Non | Non |
| `power_class` | string |  | Non | Non |
| `price_per_kwh` | string |  | Non | Non |
| `session_fee_eur` | string |  | Non | Non |
| `valid_from` | string |  | Non | Non |
| `valid_to` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.holidays_batch_raw`

- **Description** : Calendrier brut des jours feries
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/holidays_batch_raw`)
- **Volume** : 23 lignes, 2 Ko
- **Classification** : Public
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `date` | string |  | Non | Non |
| `holiday_name` | string |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `bronze.events_raw`

- **Description** : Flux Kafka ev.* brut (statuts OCPP, evenements de session) - temps reel
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/events_raw`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P2 - 90 jours

### `bronze.cdc_raw`

- **Description** : Flux CDC Debezium brut (ops.charge_points, ops.tariffs, ops.maintenance_orders)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/bronze/cdc_raw`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P2 - 90 jours

## Silver (donnees nettoyees et conformes)

### `silver.sessions_history`

- **Description** : Sessions de recharge nettoyees, typees et dedupliquees (point d'entree du controle Great Expectations)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/sessions_history`)
- **Volume** : 673625 lignes, 29.7 Mo
- **Classification** : Donnees personnelles pseudonymisees
- **Retention** : P1 - 36 mois
- **Colonnes personnelles** : `subscriber_key`

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `session_id` | string | Identifiant unique de session | Non | Non |
| `charge_point_id` | string | Borne concernee (CP-xxxx) | Non | Non |
| `subscriber_key` | string | Cle pseudonymisee de l'abonne (sub_xxxxxxxxxxxx) | Oui | Oui |
| `start_ts` | timestamp | Debut de la session | Non | Non |
| `end_ts` | timestamp | Fin de la session | Non | Non |
| `duration_min` | double | Duree en minutes | Non | Non |
| `energy_kwh` | double | Energie delivree (kWh) | Non | Non |
| `start_soc_pct` | int |  | Non | Non |
| `end_soc_pct` | int |  | Non | Non |
| `tariff_id` | string | Tarif applique | Non | Non |
| `cost_eur` | double | Montant facture (EUR) | Non | Non |
| `status` | string | COMPLETED ou INTERRUPTED | Non | Non |
| `meter_start_kwh` | double |  | Non | Non |
| `meter_end_kwh` | double |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |

### `silver.fault_intervals`

- **Description** : Intervalles de panne valides (borne, debut, fin, type, severite)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/fault_intervals`)
- **Volume** : 246 lignes, 9 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `fault_id` | string |  | Non | Non |
| `charge_point_id` | string |  | Non | Non |
| `fault_start_ts` | timestamp |  | Non | Non |
| `fault_end_ts` | timestamp |  | Non | Non |
| `fault_type` | string |  | Non | Non |
| `severity` | string |  | Non | Non |

### `silver.dim_stations`

- **Description** : Dimension stations (100) - batch consolide
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/dim_stations`)
- **Volume** : 100 lignes, 7 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | string |  | Non | Non |
| `name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `address` | string |  | Non | Non |
| `latitude` | double |  | Non | Non |
| `longitude` | double |  | Non | Non |
| `station_type` | string |  | Non | Non |
| `opening_year` | int |  | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `silver.dim_charge_points`

- **Description** : Dimension bornes (400) - batch + upserts CDC Debezium en temps reel
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/dim_charge_points`)
- **Volume** : 400 lignes, 5 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `power_kw` | double |  | Non | Non |
| `connector_type` | string |  | Non | Non |
| `firmware_version` | string |  | Non | Non |
| `status` | string | Dernier statut connu (AVAILABLE, CHARGING, FAULTED, ...) | Non | Non |
| `is_active` | boolean | Borne en service | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `silver.dim_tariffs`

- **Description** : Grille tarifaire - batch + upserts CDC Debezium
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/dim_tariffs`)
- **Volume** : 4 lignes, 2 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `tariff_id` | string |  | Non | Non |
| `power_class` | string |  | Non | Non |
| `price_per_kwh` | double |  | Non | Non |
| `session_fee_eur` | double |  | Non | Non |
| `valid_from` | date |  | Non | Non |
| `valid_to` | date |  | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `silver.holidays`

- **Description** : Jours feries (calendrier de features)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/holidays`)
- **Volume** : 23 lignes, 1 Ko
- **Classification** : Public
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `date` | date |  | Non | Non |
| `holiday_name` | string |  | Non | Non |

### `silver.maintenance_orders`

- **Description** : Ordres de maintenance des bornes - alimente par CDC Debezium
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/maintenance_orders`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P1 - 36 mois

### `silver.charger_status_events`

- **Description** : Evenements de statut OCPP valides (flux temps reel, dedupliques par event_id)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/charger_status_events`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P2 - 90 jours

### `silver.session_events`

- **Description** : Evenements de session valides (debut, metering, fin) - flux temps reel
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/session_events`)
- **Volume** : n/a lignes, n/a
- **Classification** : Donnees personnelles pseudonymisees
- **Retention** : P2 - 90 jours

### `silver.quarantine_sessions_history`

- **Description** : Sessions rejetees (raison de rejet tracee) - isolation des donnees invalides
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/quarantine_sessions_history`)
- **Volume** : 1685 lignes, 106 Ko
- **Classification** : Donnees personnelles pseudonymisees
- **Retention** : P3 - 90 jours
- **Colonnes personnelles** : `subscriber_key`

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `session_id` | string |  | Non | Non |
| `charge_point_id` | string |  | Non | Non |
| `subscriber_key` | string | Cle pseudonymisee de l'abonne | Oui | Oui |
| `start_ts` | timestamp |  | Non | Non |
| `end_ts` | timestamp |  | Non | Non |
| `duration_min` | double |  | Non | Non |
| `energy_kwh` | double |  | Non | Non |
| `start_soc_pct` | int |  | Non | Non |
| `end_soc_pct` | int |  | Non | Non |
| `tariff_id` | string |  | Non | Non |
| `cost_eur` | double |  | Non | Non |
| `status` | string |  | Non | Non |
| `meter_start_kwh` | double |  | Non | Non |
| `meter_end_kwh` | double |  | Non | Non |
| `_ingested_at` | timestamp |  | Non | Non |
| `_source_file` | string |  | Non | Non |
| `_batch_id` | string |  | Non | Non |
| `_reject_reason` | string | Motif de mise en quarantaine | Non | Non |

### `silver.quarantine_charger_status_events`

- **Description** : Evenements de statut invalides (quarantaine temps reel)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/quarantine_charger_status_events`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P3 - 90 jours

### `silver.quarantine_session_events`

- **Description** : Evenements de session invalides (quarantaine temps reel)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/silver/quarantine_session_events`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P3 - 90 jours

## Gold (donnees metier, ML et temps reel)

### `gold.dim_charge_point`

- **Description** : Dimension denormalisee borne + station + classe de puissance
- **Proprietaire** : Data Analytics / ML (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/dim_charge_point`)
- **Volume** : 400 lignes, 11 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `station_type` | string |  | Non | Non |
| `latitude` | double |  | Non | Non |
| `longitude` | double |  | Non | Non |
| `power_kw` | double |  | Non | Non |
| `power_class` | string |  | Non | Non |
| `connector_type` | string |  | Non | Non |
| `firmware_version` | string |  | Non | Non |
| `status` | string |  | Non | Non |
| `is_active` | boolean |  | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `gold.fact_sessions`

- **Description** : Fait : une ligne par session terminee, enrichie (station, ville, classe, tranche horaire)
- **Proprietaire** : Data Analytics / ML (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/fact_sessions`)
- **Volume** : 673625 lignes, 24.1 Mo
- **Classification** : Donnees personnelles pseudonymisees
- **Retention** : P1 - 36 mois
- **Colonnes personnelles** : `subscriber_key`

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `session_id` | string | Cle du fait | Non | Non |
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `station_type` | string |  | Non | Non |
| `power_class` | string |  | Non | Non |
| `connector_type` | string |  | Non | Non |
| `subscriber_key` | string | Cle pseudonymisee de l'abonne | Oui | Oui |
| `tariff_id` | string |  | Non | Non |
| `start_ts` | timestamp |  | Non | Non |
| `end_ts` | timestamp |  | Non | Non |
| `date_key` | date |  | Non | Non |
| `hour` | int |  | Non | Non |
| `day_of_week` | int |  | Non | Non |
| `is_weekend` | boolean |  | Non | Non |
| `time_band` | string | NUIT / MATIN / JOURNEE / SOIR / SOIREE | Non | Non |
| `duration_min` | double |  | Non | Non |
| `energy_kwh` | double |  | Non | Non |
| `revenue_eur` | double | Revenu de la session (EUR) | Non | Non |
| `cost_eur` | double |  | Non | Non |
| `status` | string |  | Non | Non |
| `day_type` | string | Semaine / Weekend | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `gold.station_hourly_usage`

- **Description** : Occupation horaire par station (taux d'occupation = slots occupes / capacite)
- **Proprietaire** : Data Analytics / ML (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/station_hourly_usage`)
- **Volume** : 447570 lignes, 4.0 Mo
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `day` | date |  | Non | Non |
| `hour` | int |  | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double |  | Non | Non |
| `revenue_eur` | double |  | Non | Non |
| `occupied_slots` | double |  | Non | Non |
| `capacity_slots` | bigint |  | Non | Non |
| `occupancy_rate` | double |  | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `gold.kpi_station_daily`

- **Description** : KPI quotidiens par station : sessions, energie, revenu, taux d'utilisation et de disponibilite
- **Proprietaire** : Data Analytics / ML (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/kpi_station_daily`)
- **Volume** : 53967 lignes, 1.0 Mo
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `day` | date |  | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double |  | Non | Non |
| `revenue_eur` | double |  | Non | Non |
| `avg_duration_min` | double |  | Non | Non |
| `busy_minutes` | double |  | Non | Non |
| `fault_minutes` | double | Minutes de panne cumulees sur la journee | Non | Non |
| `capacity_minutes` | double |  | Non | Non |
| `utilization_rate` | double | Temps occupe / capacite (minutes bornes x 1440) | Non | Non |
| `availability_rate` | double | 1 - (temps occupe + temps de panne) / capacite | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `gold.cube_usage`

- **Description** : Cube analytique multi-dimensions (Spark SQL GROUPING SETS) : ville, station, puissance, tranche horaire, type de jour
- **Proprietaire** : Data Analytics / ML (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/cube_usage`)
- **Volume** : 4213 lignes, 101 Ko
- **Classification** : Interne
- **Retention** : P1 - 36 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `city` | string | Ville ou 'ALL' (total) | Non | Non |
| `station_id` | string | Station ou 'ALL' | Non | Non |
| `power_class` | string | SLOW / SEMI / FAST / HPC ou 'ALL' | Non | Non |
| `time_band` | string | Tranche horaire ou 'ALL' | Non | Non |
| `day_type` | string | Semaine / Weekend ou 'ALL' | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double |  | Non | Non |
| `revenue_eur` | double |  | Non | Non |
| `avg_duration_min` | double |  | Non | Non |
| `avg_energy_kwh` | double |  | Non | Non |
| `energy_per_session` | double |  | Non | Non |
| `updated_at` | timestamp |  | Non | Non |

### `gold.ml_availability_dataset`

- **Description** : Dataset d'entrainement : disponibilite d'une borne au creneau t+30 min (features calculees a t, sans fuite)
- **Proprietaire** : Data Science (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/ml_availability_dataset`)
- **Volume** : 296832 lignes, 5.0 Mo
- **Classification** : Interne (agrege, sans identifiant abonne)
- **Retention** : P4 - 12 mois (regenere)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `slot_idx` | bigint |  | Non | Non |
| `slot_ts` | timestamp |  | Non | Non |
| `slot_date` | date |  | Non | Non |
| `label_available` | double | Cible : 1 si la borne est disponible a t+30 min | Non | Non |
| `occupied_next` | double | Borne occupee au creneau t+1 (utilise pour la cible uniquement) | Non | Non |
| `faulted_next` | double | Borne en panne au creneau t+1 (utilise pour la cible uniquement) | Non | Non |
| `connector_type` | string |  | Non | Non |
| `station_type` | string |  | Non | Non |
| `time_band` | string |  | Non | Non |
| `power_kw` | double |  | Non | Non |
| `station_nb_points` | bigint |  | Non | Non |
| `price_per_kwh` | double |  | Non | Non |
| `hour_sin` | double |  | Non | Non |
| `hour_cos` | double |  | Non | Non |
| `dow_sin` | double |  | Non | Non |
| `dow_cos` | double |  | Non | Non |
| `is_weekend` | double |  | Non | Non |
| `is_holiday` | double |  | Non | Non |
| `occupied_now` | double | Borne occupee au creneau t | Non | Non |
| `station_occupied_count` | double |  | Non | Non |
| `station_occupancy_rate` | double |  | Non | Non |
| `station_sessions_24h` | double |  | Non | Non |
| `sessions_last_2h` | double |  | Non | Non |
| `sessions_last_24h` | double |  | Non | Non |
| `sessions_last_7d` | double |  | Non | Non |
| `energy_last_24h` | double |  | Non | Non |
| `point_avg_duration_min` | double |  | Non | Non |
| `point_avg_energy_kwh` | double |  | Non | Non |
| `point_long_session_share` | double |  | Non | Non |
| `faulted_now` | double |  | Non | Non |
| `minutes_to_next_slot` | double |  | Non | Non |

### `gold.predictions_latest`

- **Description** : Dernieres predictions de disponibilite par borne (modele champion, alias MLflow 'champion')
- **Proprietaire** : Data Science (B)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/predictions_latest`)
- **Volume** : 398 lignes, 11 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase a chaque scoring

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | string |  | Non | Non |
| `station_id` | string |  | Non | Non |
| `station_name` | string |  | Non | Non |
| `city` | string |  | Non | Non |
| `power_kw` | double |  | Non | Non |
| `scored_at` | timestamp |  | Non | Non |
| `target_ts` | timestamp |  | Non | Non |
| `prob_available` | double | Probabilite estimee d'etre disponible a t+30 min | Non | Non |
| `prob_unavailable` | double |  | Non | Non |
| `predicted_available` | boolean |  | Non | Non |
| `model_name` | string |  | Non | Non |
| `model_version` | string |  | Non | Non |
| `threshold` | double |  | Non | Non |
| `risk_level` | string | HIGH (<0.50) / MEDIUM (0.50-0.75) / LOW (>=0.75) | Non | Non |

### `gold.reconciliation_hourly`

- **Description** : Reconciliation Lambda batch vs speed par heure (sessions, energie, ecart %, statut)
- **Proprietaire** : Data Engineering (A) / Orchestration (C)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/reconciliation_hourly`)
- **Volume** : 3 lignes, 3 Ko
- **Classification** : Interne
- **Retention** : P4 - 12 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `hour_ts` | timestamp |  | Non | Non |
| `batch_sessions` | bigint |  | Non | Non |
| `stream_sessions` | bigint |  | Non | Non |
| `batch_energy_kwh` | double |  | Non | Non |
| `stream_energy_kwh` | double |  | Non | Non |
| `sessions_diff_pct` | double |  | Non | Non |
| `energy_diff_pct` | double |  | Non | Non |
| `status` | string |  | Non | Non |
| `computed_at` | timestamp |  | Non | Non |

### `gold.charger_status_current`

- **Description** : Dernier etat connu de chaque borne (etat temps reel consolide)
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/charger_status_current`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P5 - ecrase en continu

### `gold.realtime_kpi_minute`

- **Description** : Metriques temps reel par minute (evenements, sessions, energie) - chemin speed
- **Proprietaire** : Data Engineering (A)
- **Stockage** : Delta Lake (`s3a://lakehouse/gold/realtime_kpi_minute`)
- **Volume** : n/a lignes, n/a
- **Classification** : Interne
- **Retention** : P2 - 90 jours

## Serving (PostgreSQL, expose BI/monitoring)

### `serving.dim_station`

- **Description** : Dimension station exposee a Superset (lecture seule)
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.dim_station`)
- **Volume** : 100 lignes, 63 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | text |  | Non | Non |
| `name` | text |  | Non | Non |
| `city` | text |  | Non | Non |
| `station_type` | text |  | Non | Non |
| `latitude` | double precision |  | Non | Non |
| `longitude` | double precision |  | Non | Non |
| `nb_charge_points` | integer |  | Non | Non |
| `max_power_kw` | double precision |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.dim_charge_point`

- **Description** : Dimension borne exposee a Superset (mise a jour batch + CDC)
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.dim_charge_point`)
- **Volume** : 400 lignes, 88 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | text |  | Non | Non |
| `station_id` | text |  | Non | Non |
| `power_kw` | double precision |  | Non | Non |
| `power_class` | text |  | Non | Non |
| `connector_type` | text |  | Non | Non |
| `firmware_version` | text |  | Non | Non |
| `status` | text |  | Non | Non |
| `is_active` | boolean |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.dim_tariff`

- **Description** : Grille tarifaire exposee a Superset
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.dim_tariff`)
- **Volume** : 4 lignes, 32 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `tariff_id` | text |  | Non | Non |
| `power_class` | text |  | Non | Non |
| `price_per_kwh` | double precision |  | Non | Non |
| `session_fee_eur` | double precision |  | Non | Non |
| `valid_from` | date |  | Non | Non |
| `valid_to` | date |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.cube_usage`

- **Description** : Cube analytique expose a Superset (source des graphiques metier)
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.cube_usage`)
- **Volume** : 4213 lignes, 840 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `city` | text |  | Non | Non |
| `station_id` | text |  | Non | Non |
| `power_class` | text |  | Non | Non |
| `time_band` | text |  | Non | Non |
| `day_type` | text |  | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double precision |  | Non | Non |
| `revenue_eur` | double precision |  | Non | Non |
| `avg_duration_min` | double precision |  | Non | Non |
| `avg_energy_kwh` | double precision |  | Non | Non |
| `energy_per_session` | double precision |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.kpi_station_daily`

- **Description** : KPI quotidiens par station exposes a Superset / Grafana
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.kpi_station_daily`)
- **Volume** : 53967 lignes, 9.7 Mo
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | text |  | Non | Non |
| `station_name` | text |  | Non | Non |
| `city` | text |  | Non | Non |
| `day` | date |  | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double precision |  | Non | Non |
| `revenue_eur` | double precision |  | Non | Non |
| `avg_duration_min` | double precision |  | Non | Non |
| `busy_minutes` | double precision |  | Non | Non |
| `fault_minutes` | double precision |  | Non | Non |
| `capacity_minutes` | double precision |  | Non | Non |
| `utilization_rate` | double precision |  | Non | Non |
| `availability_rate` | double precision |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.station_hourly_usage`

- **Description** : Occupation horaire par station exposee a Superset
- **Proprietaire** : Data Analytics (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.station_hourly_usage`)
- **Volume** : 447570 lignes, 73.1 Mo
- **Classification** : Interne
- **Retention** : P5 - ecrase (batch)

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `station_id` | text |  | Non | Non |
| `station_name` | text |  | Non | Non |
| `city` | text |  | Non | Non |
| `day` | date |  | Non | Non |
| `hour` | integer |  | Non | Non |
| `sessions` | bigint |  | Non | Non |
| `energy_kwh` | double precision |  | Non | Non |
| `revenue_eur` | double precision |  | Non | Non |
| `occupied_slots` | double precision |  | Non | Non |
| `capacity_slots` | double precision |  | Non | Non |
| `occupancy_rate` | double precision |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.predictions_latest`

- **Description** : Predictions de disponibilite a t+30 min par borne (Superset / Grafana)
- **Proprietaire** : Data Science (B) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.predictions_latest`)
- **Volume** : 398 lignes, 184 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase a chaque scoring

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | text |  | Non | Non |
| `station_id` | text |  | Non | Non |
| `station_name` | text |  | Non | Non |
| `city` | text |  | Non | Non |
| `power_kw` | double precision |  | Non | Non |
| `scored_at` | timestamp with time zone |  | Non | Non |
| `target_ts` | timestamp with time zone |  | Non | Non |
| `prob_available` | double precision |  | Non | Non |
| `prob_unavailable` | double precision |  | Non | Non |
| `predicted_available` | boolean |  | Non | Non |
| `model_name` | text |  | Non | Non |
| `model_version` | text |  | Non | Non |
| `threshold` | double precision |  | Non | Non |
| `risk_level` | text |  | Non | Non |

### `serving.model_metrics`

- **Description** : Metriques des modeles entraines (MLflow + reporting Superset)
- **Proprietaire** : Data Science (B)
- **Stockage** : PostgreSQL (`serving.model_metrics`)
- **Volume** : 4 lignes, 32 Ko
- **Classification** : Interne
- **Retention** : P4 - 12 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `run_id` | text |  | Non | Non |
| `model_name` | text |  | Non | Non |
| `model_family` | text |  | Non | Non |
| `auc_roc` | double precision |  | Non | Non |
| `auc_pr` | double precision |  | Non | Non |
| `accuracy` | double precision |  | Non | Non |
| `precision_available` | double precision |  | Non | Non |
| `recall_available` | double precision |  | Non | Non |
| `f1_available` | double precision |  | Non | Non |
| `unavailable_precision` | double precision |  | Non | Non |
| `unavailable_recall` | double precision |  | Non | Non |
| `unavailable_f1` | double precision |  | Non | Non |
| `test_rows` | integer |  | Non | Non |
| `is_champion` | boolean |  | Non | Non |
| `trained_at` | timestamp with time zone |  | Non | Non |

### `serving.realtime_charger_status`

- **Description** : Dernier etat temps reel de chaque borne (Grafana)
- **Proprietaire** : Data Engineering (A) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.realtime_charger_status`)
- **Volume** : 0 lignes, 16 Ko
- **Classification** : Interne
- **Retention** : P5 - ecrase en continu

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `charge_point_id` | text |  | Non | Non |
| `station_id` | text |  | Non | Non |
| `status` | text |  | Non | Non |
| `is_available` | boolean |  | Non | Non |
| `power_kw` | double precision |  | Non | Non |
| `last_event_ts` | timestamp with time zone |  | Non | Non |
| `active_session_id` | text |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.realtime_kpi_minute`

- **Description** : Series temporelles minute par minute (evenements, sessions, energie) pour Grafana
- **Proprietaire** : Data Engineering (A) / Restitution (C)
- **Stockage** : PostgreSQL (`serving.realtime_kpi_minute`)
- **Volume** : 0 lignes, 8 Ko
- **Classification** : Interne
- **Retention** : P2 - 90 jours

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `minute_ts` | timestamp with time zone |  | Non | Non |
| `events_total` | integer |  | Non | Non |
| `status_events` | integer |  | Non | Non |
| `session_started` | integer |  | Non | Non |
| `session_ended` | integer |  | Non | Non |
| `energy_kwh` | double precision |  | Non | Non |
| `updated_at` | timestamp with time zone |  | Non | Non |

### `serving.reconciliation`

- **Description** : Resultats de reconciliation Lambda exposes a Grafana
- **Proprietaire** : Orchestration (C)
- **Stockage** : PostgreSQL (`serving.reconciliation`)
- **Volume** : 3 lignes, 32 Ko
- **Classification** : Interne
- **Retention** : P4 - 12 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `hour_ts` | timestamp with time zone |  | Non | Non |
| `batch_sessions` | bigint |  | Non | Non |
| `stream_sessions` | bigint |  | Non | Non |
| `batch_energy_kwh` | double precision |  | Non | Non |
| `stream_energy_kwh` | double precision |  | Non | Non |
| `sessions_diff_pct` | double precision |  | Non | Non |
| `energy_diff_pct` | double precision |  | Non | Non |
| `status` | text |  | Non | Non |
| `computed_at` | timestamp with time zone |  | Non | Non |

### `serving.quality_results`

- **Description** : Historique des controles Great Expectations (taux de reussite par suite)
- **Proprietaire** : Orchestration (C)
- **Stockage** : PostgreSQL (`serving.quality_results`)
- **Volume** : 10 lignes, 63 Ko
- **Classification** : Interne
- **Retention** : P4 - 12 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `id` | bigint |  | Non | Non |
| `run_ts` | timestamp with time zone |  | Non | Non |
| `layer` | text |  | Non | Non |
| `table_name` | text |  | Non | Non |
| `suite_name` | text |  | Non | Non |
| `expectations` | integer |  | Non | Non |
| `succeeded` | integer |  | Non | Non |
| `failed` | integer |  | Non | Non |
| `success_rate` | double precision |  | Non | Non |
| `success` | boolean |  | Non | Non |
| `details` | jsonb |  | Non | Non |

### `serving.pipeline_health`

- **Description** : Journal d'observabilite des jobs batch et streaming (volumes, rejets, latence, statut)
- **Proprietaire** : Orchestration (C)
- **Stockage** : PostgreSQL (`serving.pipeline_health`)
- **Volume** : 45 lignes, 63 Ko
- **Classification** : Interne
- **Retention** : P4 - 12 mois

| Colonne | Type | Description | PII | Pseudonymisee |
|---|---|---|---|---|
| `id` | bigint |  | Non | Non |
| `recorded_at` | timestamp with time zone |  | Non | Non |
| `component` | text |  | Non | Non |
| `layer` | text |  | Non | Non |
| `table_name` | text |  | Non | Non |
| `batch_id` | text |  | Non | Non |
| `rows_in` | bigint |  | Non | Non |
| `rows_out` | bigint |  | Non | Non |
| `rows_rejected` | bigint |  | Non | Non |
| `latency_ms` | bigint |  | Non | Non |
| `status` | text |  | Non | Non |
| `details` | jsonb |  | Non | Non |

## Lineage (graphe de dependances)

| Source | Cible | Processus |
|---|---|---|
| `sessions_history.csv` | `bronze.sessions_batch_raw` | `ingest_to_bronze.py` |
| `fault_intervals.csv` | `bronze.faults_batch_raw` | `ingest_to_bronze.py` |
| `stations.csv` | `bronze.stations_batch_raw` | `ingest_to_bronze.py` |
| `charge_points.csv` | `bronze.charge_points_batch_raw` | `ingest_to_bronze.py` |
| `tariffs.csv` | `bronze.tariffs_batch_raw` | `ingest_to_bronze.py` |
| `holidays.csv` | `bronze.holidays_batch_raw` | `ingest_to_bronze.py` |
| `bronze.sessions_batch_raw` | `silver.sessions_history` | `build_silver.py` |
| `bronze.sessions_batch_raw` | `silver.quarantine_sessions_history` | `build_silver.py (rejets)` |
| `bronze.faults_batch_raw` | `silver.fault_intervals` | `build_silver.py` |
| `bronze.stations_batch_raw` | `silver.dim_stations` | `build_silver.py (MERGE)` |
| `bronze.charge_points_batch_raw` | `silver.dim_charge_points` | `build_silver.py (MERGE)` |
| `bronze.tariffs_batch_raw` | `silver.dim_tariffs` | `build_silver.py (MERGE)` |
| `bronze.holidays_batch_raw` | `silver.holidays` | `build_silver.py` |
| `ops.charge_points` | `ops.public.charge_points` | `Debezium (WAL logique)` |
| `ops.tariffs` | `ops.public.tariffs` | `Debezium (WAL logique)` |
| `ops.maintenance_orders` | `ops.public.maintenance_orders` | `Debezium (WAL logique)` |
| `ops.public.charge_points` | `bronze.cdc_raw` | `stream_pipeline.py (Kafka -> Bronze)` |
| `ops.public.tariffs` | `bronze.cdc_raw` | `stream_pipeline.py (Kafka -> Bronze)` |
| `ops.public.maintenance_orders` | `bronze.cdc_raw` | `stream_pipeline.py (Kafka -> Bronze)` |
| `bronze.cdc_raw` | `silver.dim_charge_points` | `stream_pipeline.py (MERGE CDC)` |
| `bronze.cdc_raw` | `silver.dim_tariffs` | `stream_pipeline.py (MERGE CDC)` |
| `bronze.cdc_raw` | `silver.maintenance_orders` | `stream_pipeline.py (MERGE CDC)` |
| `ev.charger_status` | `bronze.events_raw` | `stream_pipeline.py (Kafka -> Bronze)` |
| `ev.session_events` | `bronze.events_raw` | `stream_pipeline.py (Kafka -> Bronze)` |
| `bronze.events_raw` | `silver.charger_status_events` | `stream_pipeline.py (Silver)` |
| `bronze.events_raw` | `silver.session_events` | `stream_pipeline.py (Silver)` |
| `bronze.events_raw` | `gold.charger_status_current` | `stream_pipeline.py (MERGE Gold)` |
| `bronze.events_raw` | `gold.realtime_kpi_minute` | `stream_pipeline.py (MERGE Gold)` |
| `gold.charger_status_current` | `serving.realtime_charger_status` | `stream_pipeline.py (JDBC upsert)` |
| `gold.realtime_kpi_minute` | `serving.realtime_kpi_minute` | `stream_pipeline.py (JDBC upsert)` |
| `silver.sessions_history` | `gold.fact_sessions` | `build_gold.py` |
| `silver.dim_stations` | `gold.dim_charge_point` | `build_gold.py` |
| `silver.dim_charge_points` | `gold.dim_charge_point` | `build_gold.py` |
| `gold.dim_charge_point` | `gold.fact_sessions` | `build_gold.py` |
| `gold.fact_sessions` | `gold.station_hourly_usage` | `build_gold.py` |
| `gold.fact_sessions` | `gold.kpi_station_daily` | `build_gold.py` |
| `silver.fault_intervals` | `gold.kpi_station_daily` | `build_gold.py` |
| `gold.fact_sessions` | `gold.cube_usage` | `build_gold.py (Spark SQL GROUPING SETS)` |
| `silver.sessions_history` | `gold.ml_availability_dataset` | `features.py / build_features.py` |
| `gold.dim_charge_point` | `gold.ml_availability_dataset` | `features.py / build_features.py` |
| `silver.fault_intervals` | `gold.ml_availability_dataset` | `features.py / build_features.py` |
| `silver.holidays` | `gold.ml_availability_dataset` | `features.py / build_features.py` |
| `gold.ml_availability_dataset` | `mlflow.voltpredict_availability` | `train.py (Spark MLlib + MLflow)` |
| `mlflow.voltpredict_availability` | `gold.predictions_latest` | `score.py (alias champion)` |
| `gold.predictions_latest` | `serving.predictions_latest` | `score.py (export JDBC)` |
| `gold.fact_sessions` | `gold.reconciliation_hourly` | `reconcile.py` |
| `gold.realtime_kpi_minute` | `gold.reconciliation_hourly` | `reconcile.py` |
| `gold.reconciliation_hourly` | `serving.reconciliation` | `reconcile.py (export JDBC)` |
| `gold.cube_usage` | `serving.cube_usage` | `export_serving.py` |
| `gold.kpi_station_daily` | `serving.kpi_station_daily` | `export_serving.py` |
| `gold.station_hourly_usage` | `serving.station_hourly_usage` | `export_serving.py` |

## Politique de retention

| Jeu de donnees | Categorie | Duree | Base legale | Action |
|---|---|---|---|---|
| `ops.subscribers` | Donnees d'identite des abonnes (source operationnelle) | 36 mois apres la derniere session | Execution du contrat (art. 6.1.b RGPD) | Purge / anonymisation (subscriber_key conserve, identite supprimee) |
| `ops.charge_points, ops.stations, ops.tariffs, ops.maintenance_orders` | Referentiels techniques et contrats de maintenance | 5 ans (prescription contractuelle) | Interet legitime / obligation contractuelle | Archivage puis suppression |
| `ops.subscribers (identites) - acces lakehouse` | Identites abonnes | Jamais ingere dans le lakehouse | Minimisation (art. 5.1.c RGPD) | Seule la cle pseudonymisee subscriber_key circule dans Bronze/Silver/Gold |
| `lakehouse bronze.* et silver.sessions_history / fact_sessions` | Donnees de session pseudonymisees | 36 mois (historique 18 mois + marge) | Interet legitime (analytique d'usage et prevision de disponibilite) | Purge des partitions anciennes (VACUUM Delta / rétention partition) |
| `lakehouse silver.*events* / bronze.events_raw / cdc_raw` | Evenements temps reel | 90 jours | Interet legitime (supervision du reseau) | Purge des partitions Delta apres 90 jours |
| `lakehouse gold.ml_availability_dataset` | Dataset d'entrainement agrege (sans identifiant abonne) | 12 mois (regenere a chaque entrainement) | Interet legitime (ML) | Ecrasement a chaque run |
| `lakehouse gold.predictions_latest / serving.predictions_latest` | Predictions operationnelles | Ecrase a chaque scoring (historique dans MLflow) | Interet legitime (exploitation) | Remplacement complet |
| `serving.pipeline_health, quality_results, model_metrics, reconciliation` | Metadonnees techniques et journaux | 12 mois | Interet legitime (securite et observabilite) | Purge mensuelle |
| `MLflow (runs, artefacts, registre de modeles)` | Metadonnees de modeles et artefacts | 12 mois (versions du registre conservees) | Interet legitime (MLOps / tracabilite) | Purge des runs anciens, conservation du champion |

## Matrice des acces

| Role | Jeu de donnees | Acces | Justification |
|---|---|---|---|
| data_engineer (role A) | lakehouse Bronze/Silver/Gold + Postgres serving/ops | Lecture/Ecriture (admin technique) | Developpement et exploitation des pipelines d'ingestion et du lakehouse |
| data_analyst / metier (role B) | serving.cube_usage, kpi_station_daily, station_hourly_usage, dim_* | Lecture (via Superset) | Analyse des usages, pilotage des KPI |
| data_scientist (role B) | gold.ml_availability_dataset, predictions_latest, MLflow | Lecture/Ecriture | Feature engineering, entrainement, scoring |
| orchestrateur / gouvernance (role C) | Airflow, Superset, Grafana, governance.* | Administration | Orchestration, tableaux de bord, catalogue et conformite |
| superset_ro | serving.*, governance.* | SELECT uniquement | Compte de service lecture seule pour la BI (principe du moindre privilege) |
| grafana_ro | serving.*, governance.* | SELECT uniquement | Compte de service lecture seule pour le monitoring temps reel |
| dpo / referent RGPD | governance.rgpd_register, catalog_tables, catalog_columns, access_matrix, retention_policy | Lecture | Tenue du registre des traitements et controle de conformite (pas d'acces aux donnees brutes) |
| abonne (personne concernee) | ops.subscribers (donnees le concernant) | Droit d'acces, de rectification, d'effacement | Droits RGPD (art. 15 a 17) exerces via le service client |

## Registre des traitements (extrait RGPD)

| ID | Traitement | Finalite | Base legale | Retention |
|---|---|---|---|---|
| RGPD-01 | Gestion des sessions de recharge et facturation | Enregistrer les sessions, calculer l'energie et le cout, facturer l'abonne | Execution du contrat (art. 6.1.b RGPD) | 36 mois apres la derniere session |
| RGPD-02 | Supervision temps reel du reseau de bornes | Suivre l'etat des bornes (disponible, en charge, en panne), declencher la maintenance | Interet legitime - exploitation du service (art. 6.1.f) | 90 jours pour les evenements detailes, etat courant ecrase |
| RGPD-03 | Analytique d'usage et prediction de disponibilite (VoltPredict) | Produire les KPI d'utilisation, entrainer un modele de prevision de disponibilite a 30 min | Interet legitime - amelioration du service et information des usagers (art. 6.1.f) | 36 mois (sessions), 12 mois (dataset ML), predictions ecrasees |
| RGPD-04 | Gestion de la relation abonne | Identifier l'abonne, le contacter, gerer ses droits | Execution du contrat, obligations legales | 36 mois apres la derniere session |
| RGPD-05 | Journalisation, qualite et observabilite de la plateforme | Garantir la fiabilite, la tracabilite et la securite du pipeline | Interet legitime - securite et integrite du SI (art. 6.1.f) | 12 mois |
