"""Only the post-verification DP5 path may advance champion."""

import json
import os
from pathlib import Path

from mlflow import MlflowClient

from ml.common import require
from ml.registry import release_allowed
from ml.report import cached


def promote(folder, commit):
    model = json.loads((folder / "model.json").read_text())
    name, version = model["name"], model["version"]
    client = MlflowClient()
    alias = os.environ["RISK_MODEL_ALIAS"]
    require(alias == "champion" and name == os.environ["RISK_MODEL_NAME"], "Unexpected registry")
    report = cached(version)["report"]
    proof = json.loads(
        (
            Path(os.environ["RISK_CACHE"])
            / json.loads((folder / "attempt.json").read_text())["publication_id"]
            / "parity.json"
        ).read_text()
    )
    require(
        release_allowed(
            report,
            batch_parity=proof["artifact"] == model["sha256"],
            api_parity=proof["http"] > 0 and proof["max_delta"] < 1e-6,
        ),
        "Release rejected",
    )

    def verify(label):
        v = client.get_model_version_by_alias(name, label)
        require(
            str(v.version) == version
            and v.run_id == model["run_id"] == report["run_id"]
            and v.tags["sha256"] == model["sha256"]
            and v.tags["quality_passed"] == "true",
            "Registry drift",
        )

    verify("candidate")
    if not commit:
        return
    previous = client.get_registered_model(name).aliases.get(alias)
    if previous != version:
        client.set_registered_model_alias(name, alias, version)
    try:
        verify(alias)
    except Exception:
        if previous != version and client.get_registered_model(name).aliases.get(alias) == version:
            if previous:
                client.set_registered_model_alias(name, alias, previous)
            else:
                client.delete_registered_model_alias(name, alias)
        raise
