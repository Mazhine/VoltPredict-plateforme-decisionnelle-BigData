-- ===========================================================================
-- Base "serving" : couche de service consommee par Superset, Grafana et MLflow
-- Deux schemas : serving (indicateurs/ML/temps reel) et governance (catalogue)
-- ===========================================================================
\connect serving

CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS governance;

-- --------------------------- Referentiels ---------------------------------
CREATE TABLE serving.dim_station (
    station_id       TEXT PRIMARY KEY,
    name             TEXT,
    city             TEXT,
    station_type     TEXT,
    latitude         DOUBLE PRECISION,
    longitude        DOUBLE PRECISION,
    nb_charge_points INT,
    max_power_kw     DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ
);

CREATE TABLE serving.dim_charge_point (
    charge_point_id  TEXT PRIMARY KEY,
    station_id       TEXT,
    power_kw         DOUBLE PRECISION,
    power_class      TEXT,
    connector_type   TEXT,
    firmware_version TEXT,
    status           TEXT,
    is_active        BOOLEAN,
    updated_at       TIMESTAMPTZ
);

CREATE TABLE serving.dim_tariff (
    tariff_id       TEXT PRIMARY KEY,
    power_class     TEXT,
    price_per_kwh   DOUBLE PRECISION,
    session_fee_eur DOUBLE PRECISION,
    valid_from      DATE,
    valid_to        DATE,
    updated_at      TIMESTAMPTZ
);

-- --------------------------- Cube analytique ------------------------------
CREATE TABLE serving.cube_usage (
    city             TEXT NOT NULL,
    station_id       TEXT NOT NULL,
    power_class      TEXT NOT NULL,
    time_band        TEXT NOT NULL,
    day_type         TEXT NOT NULL,
    sessions         BIGINT,
    energy_kwh       DOUBLE PRECISION,
    revenue_eur      DOUBLE PRECISION,
    avg_duration_min DOUBLE PRECISION,
    avg_energy_kwh   DOUBLE PRECISION,
    energy_per_session DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ,
    PRIMARY KEY (city, station_id, power_class, time_band, day_type)
);

-- --------------------------- KPI stations ---------------------------------
CREATE TABLE serving.kpi_station_daily (
    station_id        TEXT NOT NULL,
    station_name      TEXT,
    city              TEXT,
    day               DATE NOT NULL,
    sessions          BIGINT,
    energy_kwh        DOUBLE PRECISION,
    revenue_eur       DOUBLE PRECISION,
    avg_duration_min  DOUBLE PRECISION,
    busy_minutes      DOUBLE PRECISION,
    fault_minutes     DOUBLE PRECISION,
    capacity_minutes  DOUBLE PRECISION,
    utilization_rate  DOUBLE PRECISION,
    availability_rate DOUBLE PRECISION,
    updated_at        TIMESTAMPTZ,
    PRIMARY KEY (station_id, day)
);

CREATE TABLE serving.station_hourly_usage (
    station_id      TEXT NOT NULL,
    station_name    TEXT,
    city            TEXT,
    day             DATE NOT NULL,
    hour            INT NOT NULL,
    sessions        BIGINT,
    energy_kwh      DOUBLE PRECISION,
    revenue_eur     DOUBLE PRECISION,
    occupied_slots  DOUBLE PRECISION,
    capacity_slots  DOUBLE PRECISION,
    occupancy_rate  DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ,
    PRIMARY KEY (station_id, day, hour)
);

-- --------------------------- ML -------------------------------------------
CREATE TABLE serving.predictions_latest (
    charge_point_id    TEXT PRIMARY KEY,
    station_id         TEXT,
    station_name       TEXT,
    city               TEXT,
    power_kw           DOUBLE PRECISION,
    scored_at          TIMESTAMPTZ,
    target_ts          TIMESTAMPTZ,
    prob_available     DOUBLE PRECISION,
    prob_unavailable   DOUBLE PRECISION,
    predicted_available BOOLEAN,
    model_name         TEXT,
    model_version      TEXT,
    threshold          DOUBLE PRECISION,
    risk_level         TEXT
);

CREATE TABLE serving.model_metrics (
    run_id        TEXT,
    model_name    TEXT,
    model_family  TEXT,
    auc_roc       DOUBLE PRECISION,
    auc_pr        DOUBLE PRECISION,
    accuracy      DOUBLE PRECISION,
    precision_available DOUBLE PRECISION,
    recall_available    DOUBLE PRECISION,
    f1_available        DOUBLE PRECISION,
    unavailable_precision DOUBLE PRECISION,
    unavailable_recall    DOUBLE PRECISION,
    unavailable_f1        DOUBLE PRECISION,
    test_rows     INT,
    is_champion   BOOLEAN,
    trained_at    TIMESTAMPTZ,
    PRIMARY KEY (run_id, model_name)
);

-- --------------------------- Temps reel -----------------------------------
CREATE TABLE serving.realtime_charger_status (
    charge_point_id  TEXT PRIMARY KEY,
    station_id       TEXT,
    status           TEXT,
    is_available     BOOLEAN,
    power_kw         DOUBLE PRECISION,
    last_event_ts    TIMESTAMPTZ,
    active_session_id TEXT,
    updated_at       TIMESTAMPTZ
);

CREATE TABLE serving.realtime_kpi_minute (
    minute_ts          TIMESTAMPTZ PRIMARY KEY,
    events_total       INT,
    status_events      INT,
    session_started    INT,
    session_ended      INT,
    energy_kwh         DOUBLE PRECISION,
    updated_at         TIMESTAMPTZ
);

-- --------------------------- Reconciliation Lambda ------------------------
CREATE TABLE serving.reconciliation (
    hour_ts            TIMESTAMPTZ PRIMARY KEY,
    batch_sessions     BIGINT,
    stream_sessions    BIGINT,
    batch_energy_kwh   DOUBLE PRECISION,
    stream_energy_kwh  DOUBLE PRECISION,
    sessions_diff_pct  DOUBLE PRECISION,
    energy_diff_pct    DOUBLE PRECISION,
    status             TEXT,
    computed_at        TIMESTAMPTZ
);

-- --------------------------- Qualite & observabilite ----------------------
CREATE TABLE serving.quality_results (
    id             BIGSERIAL PRIMARY KEY,
    run_ts         TIMESTAMPTZ,
    layer          TEXT,
    table_name     TEXT,
    suite_name     TEXT,
    expectations   INT,
    succeeded      INT,
    failed         INT,
    success_rate   DOUBLE PRECISION,
    success        BOOLEAN,
    details        JSONB
);

CREATE TABLE serving.pipeline_health (
    id            BIGSERIAL PRIMARY KEY,
    recorded_at   TIMESTAMPTZ,
    component     TEXT,
    layer         TEXT,
    table_name    TEXT,
    batch_id      TEXT,
    rows_in       BIGINT,
    rows_out      BIGINT,
    rows_rejected BIGINT,
    latency_ms    BIGINT,
    status        TEXT,
    details       JSONB
);

-- --------------------------- Gouvernance ----------------------------------
CREATE TABLE governance.catalog_tables (
    table_name    TEXT PRIMARY KEY,
    layer         TEXT,
    format        TEXT,
    owner         TEXT,
    description   TEXT,
    classification TEXT,
    retention     TEXT,
    row_count     BIGINT,
    size_mb       DOUBLE PRECISION,
    last_updated  TIMESTAMPTZ,
    pii_columns   TEXT,
    updated_at    TIMESTAMPTZ
);

CREATE TABLE governance.catalog_columns (
    table_name      TEXT NOT NULL,
    column_name     TEXT NOT NULL,
    data_type       TEXT,
    description     TEXT,
    is_pii          BOOLEAN DEFAULT FALSE,
    is_pseudonymized BOOLEAN DEFAULT FALSE,
    policy          TEXT,
    PRIMARY KEY (table_name, column_name)
);

CREATE TABLE governance.lineage_edges (
    source      TEXT NOT NULL,
    target      TEXT NOT NULL,
    process     TEXT NOT NULL,
    layer_from  TEXT,
    layer_to    TEXT,
    updated_at  TIMESTAMPTZ,
    PRIMARY KEY (source, target, process)
);

CREATE TABLE governance.retention_policy (
    dataset        TEXT PRIMARY KEY,
    category       TEXT,
    retention_period TEXT,
    legal_basis    TEXT,
    action         TEXT,
    updated_at     TIMESTAMPTZ
);

CREATE TABLE governance.access_matrix (
    role_name   TEXT NOT NULL,
    dataset     TEXT NOT NULL,
    access_level TEXT,
    justification TEXT,
    PRIMARY KEY (role_name, dataset)
);

CREATE TABLE governance.rgpd_register (
    id             TEXT PRIMARY KEY,
    processing     TEXT,
    purpose        TEXT,
    data_categories TEXT,
    data_subjects  TEXT,
    legal_basis    TEXT,
    recipients     TEXT,
    retention      TEXT,
    measures       TEXT,
    updated_at     TIMESTAMPTZ
);
