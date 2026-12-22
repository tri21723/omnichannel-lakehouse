"""Register only the frozen clean candidate. M2 never writes the champion alias."""

import json
import logging
import os
import tempfile
from pathlib import Path

import mlflow
import numpy as np
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from ml.common import PROTOCOL as P
from ml.common import require, root, save, sha
from ml.dataset import build
from ml.evaluate import gate
from ml.features import COLUMNS, CONTRACT, vectorize
from ml.inference import Predictor


def selected():
    state = json.loads((root() / "selected.json").read_text())
    folder = root() / "runs" / state["run_id"]
    require(sha(folder / "decision.json") == state["decision"], "Decision changed")
    decision = json.loads((folder / "decision.json").read_text())
    require(
        decision["run_id"] == state["run_id"] and decision["manifest"]["protocol"] == P,
        "Protocol or run changed",
    )
    require(sha(folder / "bundle.json") == decision["sha256"], "Candidate artifact changed")
    model = Predictor.load(folder / "bundle.json")
    require(
        model.bundle["codec"]["columns"] == COLUMNS and decision["contract"] == CONTRACT,
        "Unapproved feature set",
    )
    return folder, decision, model


def release_allowed(report, *, batch_parity=False, api_parity=False):
    return (
        report.get("experiment") == "E5"
        and report.get("quality_passed") is True
        and report.get("verified") is True
        and batch_parity
        and api_parity
    )


def point_candidate(client, name, version, verify, *, alias="candidate"):
    require(alias == "candidate" or alias.startswith("rollback_probe_"), "Unsafe candidate alias")
    previous = client.get_registered_model(name).aliases.get(alias)
    if previous == version:
        verify()
        return
    client.set_registered_model_alias(name, alias, version)
    try:
        verify()
    except Exception:
        current = client.get_registered_model(name).aliases.get(alias)
        if current != version:
            raise RuntimeError("Concurrent alias change; refusing rollback") from None
        if previous:
            client.set_registered_model_alias(name, alias, previous)
        else:
            client.delete_registered_model_alias(name, alias)
        raise


def verify_artifact(client, name, version, decision, model, rows):
    entry = client.get_model_version(name, version)
    require(
        entry.run_id == decision["run_id"] and entry.tags["sha256"] == decision["sha256"],
        "Registry provenance mismatch",
    )
    examples = rows.loc[rows.split == "validation"].head(100)
    x = vectorize(examples, model.bundle["medians"])
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(
            mlflow.artifacts.download_artifacts(
                artifact_uri=f"models:/{name}/{version}", dst_path=tmp
            )
        )
        require(sha(local / "data/bundle.json") == decision["sha256"], "Model digest mismatch")
        deployed = mlflow.pyfunc.load_model(str(local))
        diff = float(np.max(np.abs(deployed.predict(x) - model.predict_orders(examples))))
        require(diff < 1e-6, "Pyfunc round-trip mismatch")
    return diff


def register(decision, model, report, rows):
    client = MlflowClient()
    name = os.environ["RISK_MODEL_NAME"]
    rid = decision["run_id"]
    require(report["experiment"] == "E5" and report["run_id"] == rid, "Only clean E5 may register")
    try:
        client.get_registered_model(name)
    except MlflowException as exc:
        if exc.error_code != "RESOURCE_DOES_NOT_EXIST":
            raise
        client.create_registered_model(name)
    require(
        report["quality_passed"] == gate(report["results"]["E5"], report["results"]["prevalence"]),
        "Inconsistent release gate",
    )
    source = client.get_run(rid).info.artifact_uri + "/model"
    versions = [v for v in client.search_model_versions(f"name = '{name}'") if v.run_id == rid]
    require(len(versions) <= 1, "Ambiguous candidate")
    entry = (
        versions[0]
        if versions
        else client.create_model_version(
            name,
            source,
            run_id=rid,
            tags=dict(
                sha256=decision["sha256"],
                experiment="E5",
                protocol=P["version"],
                quality_passed=str(report["quality_passed"]).lower(),
            ),
        )
    )
    version = str(entry.version)
    diff = verify_artifact(client, name, version, decision, model, rows)

    def verify():
        alias = client.get_model_version_by_alias(name, "candidate")
        require(alias.run_id == rid and str(alias.version) == version, "Alias readback failed")

    report.update(version=version, name=name, verified=True, round_trip_delta=diff)
    require(not release_allowed(report), "Missing batch and API parity")
    dest = root() / "versions" / version
    save(dest / "decision.json", decision)
    save(dest / "report.json", report)
    client.log_artifact(rid, str(dest / "report.json"))
    point_candidate(client, name, version, verify)
    save(
        root() / "candidate.json",
        dict(
            version=version,
            run_id=rid,
            sha256=decision["sha256"],
            report_sha256=sha(dest / "report.json"),
        ),
    )
    return version


def verify():
    _, decision, model = selected()
    pointer = json.loads((root() / "candidate.json").read_text())
    version = pointer["version"]
    path = root() / "versions" / version / "report.json"
    require(sha(path) == pointer["report_sha256"], "Cached report changed")
    report = json.loads(path.read_text())
    client = MlflowClient()
    name = os.environ["RISK_MODEL_NAME"]
    alias = client.get_model_version_by_alias(name, "candidate")
    require(
        str(alias.version) == version
        and pointer["run_id"] == decision["run_id"] == report["run_id"] == alias.run_id,
        "Candidate mismatch",
    )
    rows, manifest = build()
    require(manifest == decision["manifest"], "Input changed")
    diff = verify_artifact(client, name, version, decision, model, rows)
    require(not release_allowed(report), "Premature release")
    logging.info(
        json.dumps(
            dict(
                event="candidate_verified",
                version=version,
                round_trip_delta=diff,
                quality_passed=report["quality_passed"],
                champion=client.get_registered_model(name).aliases.get(
                    os.environ["RISK_MODEL_ALIAS"]
                ),
            )
        )
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    verify()
