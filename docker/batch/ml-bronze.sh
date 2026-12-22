#!/bin/sh
set -eu
export PROBE_SECRET
PROBE_SECRET=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
project="mlbronze-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
stack() {
    docker compose --env-file .env.example -p "$project" -f docker/compose.ml-bronze-test.yml --profile batch "$@"
}
trap 'stack down' EXIT
stack build generator spark-submit
stack up -d --wait postgres minio
{
    cat <<'SQL'
\getenv secret POSTGRES_PASSWORD
CREATE ROLE spark_writer;
CREATE ROLE generator LOGIN PASSWORD :'secret';
CREATE ROLE spark_reader LOGIN PASSWORD :'secret';
SQL
    cat sql/postgres/001_walmart.sql
    echo 'GRANT USAGE ON SCHEMA walmart TO generator, spark_reader;'
    echo 'GRANT SELECT ON ALL TABLES IN SCHEMA walmart TO spark_reader;'
    echo 'GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA walmart TO generator;'
} | stack exec -T postgres psql -X -v ON_ERROR_STOP=1 -U postgres
stack run -T --rm generator < docker/batch/ml_sources.py
stack run -T --rm spark-submit < docker/batch/ml_bronze.py
