-- ===========================================================================
-- Droits en lecture seule pour Superset et Grafana (moindre privilege)
-- ===========================================================================
\connect serving

GRANT CONNECT ON DATABASE serving TO superset_ro, grafana_ro;
GRANT USAGE ON SCHEMA serving TO superset_ro, grafana_ro;
GRANT USAGE ON SCHEMA governance TO superset_ro, grafana_ro;

GRANT SELECT ON ALL TABLES IN SCHEMA serving TO superset_ro, grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA governance TO superset_ro, grafana_ro;

ALTER DEFAULT PRIVILEGES FOR ROLE voltpredict IN SCHEMA serving
    GRANT SELECT ON TABLES TO superset_ro, grafana_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE voltpredict IN SCHEMA governance
    GRANT SELECT ON TABLES TO superset_ro, grafana_ro;

-- Les roles lecture seule ne peuvent rien ecrire
REVOKE CREATE ON SCHEMA serving FROM superset_ro, grafana_ro;
REVOKE CREATE ON SCHEMA governance FROM superset_ro, grafana_ro;
