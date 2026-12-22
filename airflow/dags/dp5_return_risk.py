"""Manual DP5 candidate only. Active release remains gated by API parity."""

import os

from omnichannel.common import DS, RUN_ID, RUN_ID_PATTERN, dag_kwargs, spark_task

from airflow.sdk import DAG, Param

config = dag_kwargs(
    "dp5_return_risk",
    "Check pinned ML inputs, score a candidate and verify both stores. No promotion.",
    ["ml", "risk"],
)
config["params"] = {
    "dataset_run_id": Param(
        os.environ.get("RISK_RUN_ID", "a357ac39beb97a574d58"), type="string", pattern=RUN_ID_PATTERN
    ),
    "model_version": Param(
        os.environ.get("RISK_VERSION", "1"), type="string", pattern="^[1-9][0-9]*$"
    ),
}
script = "dp5_return_risk/main.py"
args = [
    "--run-id",
    RUN_ID,
    "--run-date",
    DS,
    "--model-version",
    "{{ params.model_version }}",
    "--mode",
    "full",
]
with DAG(**config):
    preflight = spark_task("risk_preflight", script, [*args, "--preflight"], "verify")
    score = spark_task("risk_score", script, args, "warehouse")
    verify = spark_task("risk_verify", script, [*args, "--verify"], "verify")
    preflight >> score >> verify
