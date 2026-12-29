#!/bin/bash
# Rôles à moindre privilège + bases annexes (MLflow, Airflow).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE DATABASE mlflow;
  CREATE DATABASE airflow;

  -- Debezium : réplication logique + lecture des seules tables publiées
  CREATE ROLE ${DEBEZIUM_USER} WITH LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}';

  -- Lecteur (Grafana, OpenMetadata, outils BI) : lecture seule
  CREATE ROLE ${READER_USER} WITH LOGIN PASSWORD '${READER_PASSWORD}';
EOSQL
