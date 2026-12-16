-- Analytics database for Grafana, kept apart from Airflow's metadata DB.
--   analytics    : owner, used by the export task (storage/export_to_postgres.py)
--   analytics_ro : read-only, used by Grafana
-- Runs only when the Postgres data volume is first initialised.

CREATE ROLE analytics LOGIN PASSWORD 'analytics';
CREATE ROLE analytics_ro LOGIN PASSWORD 'analytics_ro';

CREATE DATABASE analytics OWNER analytics;
REVOKE ALL ON DATABASE analytics FROM PUBLIC;
GRANT CONNECT ON DATABASE analytics TO analytics_ro;
-- Keep the new roles out of Airflow's metadata DB (POSTGRES_DB) and the default DB.
REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;

\connect analytics

GRANT USAGE ON SCHEMA public TO analytics_ro;
-- The export drops and recreates its table each run, so grant on future tables.
ALTER DEFAULT PRIVILEGES FOR ROLE analytics IN SCHEMA public
    GRANT SELECT ON TABLES TO analytics_ro;
