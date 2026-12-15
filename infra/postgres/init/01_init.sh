#!/usr/bin/env bash
set -euo pipefail

# Validates required environment variables and initializes Postgres databases and least-privilege roles.
required_vars=(
  "CDC_PASSWORD"
  "INGEST_DB_PASSWORD"
  "APP_DB_PASSWORD"
  "AIRFLOW_DB_PASSWORD"
  "LITELLM_DB_PASSWORD"
  "LANGFUSE_DB_PASSWORD"
  "AGENT_DB_PASSWORD"
)

for var_name in "${required_vars[@]}"; do
  if [[ -z "${!var_name:-}" ]]; then
    echo "ERROR: Required environment variable ${var_name} is not set." >&2
    exit 1
  fi
done

PG_USER="${POSTGRES_USER:-postgres}"
PG_DB="${POSTGRES_DB:-postgres}"

psql -v ON_ERROR_STOP=1 \
  --username "${PG_USER}" \
  --dbname "${PG_DB}" \
  -v cdc_password="${CDC_PASSWORD}" \
  -v ingest_password="${INGEST_DB_PASSWORD}" \
  -v app_password="${APP_DB_PASSWORD}" \
  -v airflow_password="${AIRFLOW_DB_PASSWORD}" \
  -v litellm_password="${LITELLM_DB_PASSWORD}" \
  -v langfuse_password="${LANGFUSE_DB_PASSWORD}" \
  -v agent_password="${AGENT_DB_PASSWORD}" <<'EOSQL'
-- Create least-privilege roles idempotently
SELECT format('CREATE ROLE cdc WITH REPLICATION LOGIN PASSWORD %L', :'cdc_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc')\gexec
SELECT format('ALTER ROLE cdc WITH REPLICATION LOGIN PASSWORD %L', :'cdc_password')\gexec

SELECT format('CREATE ROLE ingest WITH LOGIN PASSWORD %L', :'ingest_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ingest')\gexec
SELECT format('ALTER ROLE ingest WITH LOGIN PASSWORD %L', :'ingest_password')\gexec

SELECT format('CREATE ROLE agent_app WITH LOGIN PASSWORD %L', :'app_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_app')\gexec
SELECT format('ALTER ROLE agent_app WITH LOGIN PASSWORD %L', :'app_password')\gexec

SELECT format('CREATE ROLE airflow WITH LOGIN PASSWORD %L', :'airflow_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow')\gexec
SELECT format('ALTER ROLE airflow WITH LOGIN PASSWORD %L', :'airflow_password')\gexec

SELECT format('CREATE ROLE litellm WITH LOGIN PASSWORD %L', :'litellm_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'litellm')\gexec
SELECT format('ALTER ROLE litellm WITH LOGIN PASSWORD %L', :'litellm_password')\gexec

SELECT format('CREATE ROLE langfuse WITH LOGIN PASSWORD %L', :'langfuse_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'langfuse')\gexec
SELECT format('ALTER ROLE langfuse WITH LOGIN PASSWORD %L', :'langfuse_password')\gexec

SELECT format('CREATE ROLE agent_state WITH LOGIN PASSWORD %L', :'agent_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_state')\gexec
SELECT format('ALTER ROLE agent_state WITH LOGIN PASSWORD %L', :'agent_password')\gexec

-- Create databases idempotently
SELECT 'CREATE DATABASE capstone'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'capstone')\gexec

SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow')\gexec

SELECT 'CREATE DATABASE litellm OWNER litellm'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'litellm')\gexec

SELECT 'CREATE DATABASE langfuse OWNER langfuse'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'langfuse')\gexec

SELECT 'CREATE DATABASE agent OWNER agent_state'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'agent')\gexec

GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
EOSQL

echo "Postgres databases and roles initialized successfully."
