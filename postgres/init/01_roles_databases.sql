-- ===========================================================================
-- VoltPredict - creation des roles et des bases
-- POSTGRES_USER=voltpredict (superutilisateur local, proprietaire des bases)
-- ===========================================================================
CREATE ROLE superset_ro LOGIN PASSWORD 'superset_ro';
CREATE ROLE grafana_ro  LOGIN PASSWORD 'grafana_ro';

CREATE DATABASE ops      OWNER voltpredict;
CREATE DATABASE serving  OWNER voltpredict;
CREATE DATABASE airflow  OWNER voltpredict;
CREATE DATABASE superset OWNER voltpredict;
CREATE DATABASE mlflow   OWNER voltpredict;

ALTER DATABASE ops     SET timezone TO 'Europe/Paris';
ALTER DATABASE serving SET timezone TO 'Europe/Paris';
ALTER DATABASE airflow SET timezone TO 'Europe/Paris';
ALTER DATABASE superset SET timezone TO 'Europe/Paris';
ALTER DATABASE mlflow  SET timezone TO 'Europe/Paris';
