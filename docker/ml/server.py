"""Keep the PostgreSQL URI out of compose commands and logs."""

import os
from urllib.parse import quote

env = os.environ
password = quote(env.pop("MLFLOW_DB_PASSWORD"), safe="")
env["MLFLOW_BACKEND_STORE_URI"] = f"postgresql+psycopg2://mlflow:{password}@postgres:5432/mlflow"
os.execvp(
    "mlflow",
    [
        "mlflow",
        "server",
        "--host",
        "0.0.0.0",
        "--port",
        "5000",
        "--workers",
        "1",
        "--allowed-hosts",
        "mlflow:5000,localhost:*,127.0.0.1:*",
        "--serve-artifacts",
        "--artifacts-destination",
        "s3://" + env["MLFLOW_S3_BUCKET"],
    ],
)
