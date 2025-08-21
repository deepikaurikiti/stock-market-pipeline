#!/bin/bash

set -e

# The Airflow executor
: "${AIRFLOW__CORE__EXECUTOR:=CeleryExecutor}"

# Wait for postgres
if [ "$1" = "webserver" ] || [ "$1" = "worker" ] || [ "$1" = "scheduler" ] || [ "$1" = "triggerer" ]; then
  until PGPASSWORD=$POSTGRES_PASSWORD psql -h "postgres" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c '\q'; do
    >&2 echo "Postgres is unavailable - sleeping"
    sleep 1
  done
  >&2 echo "Postgres is up - continuing"
fi

# Initialize the database
if [ "$1" = "webserver" ]; then
  airflow db init
  airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin
fi

exec airflow "$@"
