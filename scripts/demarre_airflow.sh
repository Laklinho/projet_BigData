#!/bin/bash
set -e
airflow db migrate
airflow users create --username admin --firstname Admin --lastname Trafic --role Admin \
  --email admin@example.com --password "$AIRFLOW_ADMIN_PASSWORD" || true
airflow scheduler &
exec airflow webserver --port 8080
