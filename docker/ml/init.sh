#!/bin/sh
set -eu
test "$MLFLOW_S3_BUCKET" = mlflow
test "$MLFLOW_S3_ACCESS_KEY" = mlflow_local
mc alias set local "$MLFLOW_S3_ENDPOINT_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing "local/$MLFLOW_S3_BUCKET"
mc admin user add local "$MLFLOW_S3_ACCESS_KEY" "$MLFLOW_S3_SECRET_KEY" >/dev/null
mc admin policy create local mlflow /bootstrap/policies/mlflow.json >/dev/null
mc admin policy attach local mlflow --user "$MLFLOW_S3_ACCESS_KEY" >/dev/null
