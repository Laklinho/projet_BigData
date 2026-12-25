#!/bin/bash
# Rôles séparés selon le principe du moindre privilège, puis tables métier.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE ROLE simulateur LOGIN PASSWORD '${SIMULATEUR_PASSWORD}';
CREATE ROLE debezium LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}';
CREATE ROLE pipeline LOGIN PASSWORD '${PIPELINE_PASSWORD}';
CREATE ROLE bi LOGIN PASSWORD '${BI_PASSWORD}';
CREATE DATABASE trafic;
CREATE DATABASE service OWNER pipeline;
CREATE DATABASE airflow OWNER pipeline;
CREATE DATABASE superset OWNER pipeline;
REVOKE CONNECT ON DATABASE trafic, service, airflow, superset FROM PUBLIC;
GRANT CONNECT ON DATABASE trafic TO simulateur, debezium;
GRANT CONNECT ON DATABASE service TO bi;
SQL

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d trafic <<'SQL'
CREATE SCHEMA trafic;
CREATE TABLE trafic.troncons (
  troncon_id text PRIMARY KEY,
  nom text NOT NULL,
  arrondissement text NOT NULL,
  type_route text NOT NULL,
  voies int NOT NULL,
  vitesse_libre_kmh double precision NOT NULL,
  capacite_vh_h int NOT NULL,
  latitude double precision NOT NULL,
  longitude double precision NOT NULL
);
CREATE TABLE trafic.mesures (
  mesure_id bigserial PRIMARY KEY,
  troncon_id text NOT NULL,
  horodatage timestamptz NOT NULL,
  debit_vh_h double precision,
  vitesse_kmh double precision,
  occupation_pct double precision
);
CREATE INDEX ON trafic.mesures (horodatage);
CREATE TABLE trafic.meteo (
  meteo_id bigserial PRIMARY KEY,
  horodatage timestamptz NOT NULL,
  pluie_mm_h double precision,
  temperature_c double precision,
  origine text
);
CREATE TABLE trafic.incidents (
  incident_id bigserial PRIMARY KEY,
  troncon_id text NOT NULL,
  type_incident text NOT NULL,
  gravite int NOT NULL,
  debut timestamptz NOT NULL,
  fin timestamptz,
  declarant_nom text,
  declarant_telephone text
);
ALTER TABLE trafic.incidents REPLICA IDENTITY FULL;
GRANT USAGE ON SCHEMA trafic TO simulateur, debezium;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA trafic TO simulateur;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA trafic TO simulateur;
GRANT SELECT ON ALL TABLES IN SCHEMA trafic TO debezium;
CREATE PUBLICATION pub_trafic FOR TABLE trafic.troncons, trafic.mesures, trafic.meteo, trafic.incidents;
SQL

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d service <<'SQL'
CREATE SCHEMA gold AUTHORIZATION pipeline;
GRANT USAGE ON SCHEMA gold TO bi;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA gold GRANT SELECT ON TABLES TO bi;
SQL
