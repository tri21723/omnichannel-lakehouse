"""Exercise the MLflow role, artifact proxy and scoped object-store identity."""

import logging
import os
import tempfile
from pathlib import Path

import boto3
import mlflow
import psycopg2
from botocore.exceptions import ClientError

from ml.common import require


def main():
    env = os.environ
    with (
        psycopg2.connect(
            host="postgres", dbname="mlflow", user="mlflow", password=env["MLFLOW_DB_PASSWORD"]
        ) as db,
        db.cursor() as cur,
    ):
        cur.execute("SELECT current_database(), has_database_privilege('sources','CONNECT')")
        require(cur.fetchone() == ("mlflow", False), "Unexpected MLflow database privilege")
    s3 = boto3.client("s3", endpoint_url=env["MLFLOW_S3_ENDPOINT_URL"])
    for bucket in ("raw", "lakehouse"):
        try:
            s3.list_objects_v2(Bucket=bucket, MaxKeys=1)
        except ClientError as e:
            require(e.response["Error"]["Code"] == "AccessDenied", "Unexpected S3 error")
        else:
            raise ValueError("Unexpected object store access")
    mlflow.set_tracking_uri(env["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment("return-risk-smoke")
    with mlflow.start_run() as run, tempfile.TemporaryDirectory() as tmp:
        mlflow.log_text("artifact-round-trip", "probe.txt")
        path = mlflow.artifacts.download_artifacts(
            run_id=run.info.run_id, artifact_path="probe.txt", dst_path=tmp
        )
        require(Path(path).read_text() == "artifact-round-trip", "Artifact mismatch")
        require(run.info.artifact_uri.startswith("mlflow-artifacts:"), "Proxy required")
    with (
        psycopg2.connect(
            host="postgres", dbname="mlflow", user="mlflow", password=env["MLFLOW_DB_PASSWORD"]
        ) as db,
        db.cursor() as cur,
    ):
        cur.execute("SELECT count(*) FROM runs WHERE run_uuid=%s", (run.info.run_id,))
        require(cur.fetchone() == (1,), "Tracking server did not write to PostgreSQL")
    prefix = run.info.artifact_uri.split(":/", 1)[1].lstrip("/")
    s3.head_object(Bucket=env["MLFLOW_S3_BUCKET"], Key=prefix + "/probe.txt")
    logging.info("mlflow_role_and_artifact_verified")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
