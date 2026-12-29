#!/bin/bash
# Initialise la base Airflow, crée l'administrateur, puis lance le scheduler + webserver.
set -e
airflow db migrate
airflow users create --role Admin --username "${AIRFLOW_ADMIN_USER}" \
  --password "${AIRFLOW_ADMIN_PASSWORD}" --firstname Admin --lastname ITicket \
  --email admin@iticket.local 2>/dev/null || true
airflow scheduler &
exec airflow webserver --port 8080
