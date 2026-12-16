-- ===========================================================================
-- Base operationnelle "ops" : source des flux CDC Debezium
-- Les donnees d'identite (subscribers) restent confinees ici (RGPD).
-- ===========================================================================
\connect ops

CREATE TABLE stations (
    station_id     TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    city           TEXT NOT NULL,
    address        TEXT,
    latitude       DOUBLE PRECISION,
    longitude      DOUBLE PRECISION,
    station_type   TEXT,
    opening_year   INT
);

CREATE TABLE charge_points (
    charge_point_id TEXT PRIMARY KEY,
    station_id      TEXT NOT NULL REFERENCES stations(station_id),
    power_kw        DOUBLE PRECISION NOT NULL,
    connector_type  TEXT,
    firmware_version TEXT,
    status          TEXT DEFAULT 'AVAILABLE',
    is_active       BOOLEAN DEFAULT TRUE,
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE subscribers (
    subscriber_key TEXT PRIMARY KEY,
    full_name      TEXT,
    email          TEXT,
    plate_number   TEXT,
    created_at     TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE tariffs (
    tariff_id      TEXT PRIMARY KEY,
    power_class    TEXT,
    price_per_kwh  DOUBLE PRECISION,
    session_fee_eur DOUBLE PRECISION,
    valid_from     DATE,
    valid_to       DATE,
    updated_at     TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE maintenance_orders (
    order_id       TEXT PRIMARY KEY,
    charge_point_id TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL,
    closed_at      TIMESTAMPTZ,
    fault_type     TEXT,
    priority       TEXT,
    status         TEXT,
    technician_code TEXT,
    updated_at     TIMESTAMPTZ DEFAULT NOW()
);

-- Publication logique utilisee par Debezium (pgoutput)
ALTER TABLE stations           REPLICA IDENTITY FULL;
ALTER TABLE charge_points      REPLICA IDENTITY FULL;
ALTER TABLE tariffs            REPLICA IDENTITY FULL;
ALTER TABLE maintenance_orders REPLICA IDENTITY FULL;
