#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v cdc_pw="$CDC_PASSWORD" \
  -v ingest_pw="$INGEST_DB_PASSWORD" \
  -v app_pw="$APP_DB_PASSWORD" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v litellm_pw="$LITELLM_DB_PASSWORD" \
  -v langfuse_pw="$LANGFUSE_DB_PASSWORD" \
  -v agent_pw="$AGENT_DB_PASSWORD" <<'EOSQL'
-- Enable pgvector in default postgres DB
CREATE EXTENSION IF NOT EXISTS vector;

-- Least-privilege roles
CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD :'cdc_pw';
CREATE ROLE ingest WITH LOGIN PASSWORD :'ingest_pw';
CREATE ROLE agent_app WITH LOGIN PASSWORD :'app_pw';
CREATE ROLE airflow WITH LOGIN PASSWORD :'airflow_pw';
CREATE ROLE litellm WITH LOGIN PASSWORD :'litellm_pw';
CREATE ROLE langfuse WITH LOGIN PASSWORD :'langfuse_pw';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_pw';

-- Application databases
CREATE DATABASE capstone;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

REVOKE ALL ON DATABASE capstone FROM PUBLIC;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
REVOKE ALL ON DATABASE litellm FROM PUBLIC;
REVOKE ALL ON DATABASE langfuse FROM PUBLIC;
REVOKE ALL ON DATABASE agent FROM PUBLIC;

GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
EOSQL
