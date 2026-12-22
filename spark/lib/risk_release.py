"""Gate the active DP5 writer on the exact M3 publication exercised by the API."""

import json
import os
import shutil
from pathlib import Path

from spark.jobs.risk_inputs import sha
from spark.lib.return_risk import check, digest, reconcile
from spark.lib.return_risk_input import worker

ACTIVE = {"candidate": False, "active": True}[os.getenv("DP5_TARGET", "candidate")]
PREFIX = "" if ACTIVE else "candidate_"


def check_proof(record, proof, report):
    pins = record["pins"]
    model = pins["model"]
    check(
        record["status"] == "completed"
        and digest(pins) == proof["publication"] == record["publication_id"]
        and proof["artifact"] == model["sha256"]
        and proof["orders"] == pins["orders"] > 0
        and proof["http"] >= min(50, pins["orders"])
        and 0 <= proof["max_delta"] < 1e-6,
        "Insufficient batch/API parity",
    )
    check(
        digest(report) == model["report_hash"]
        and report["verified"]
        and report["quality_passed"]
        and report["experiment"] == "E5"
        and report["version"] == model["version"]
        and report["run_id"] == model["run_id"],
        "Unverified E5 report",
    )


def stage(root: Path, args, inputs):
    check(not args.test_recovery and not args.fail_after, "Recovery probes are candidate only")
    source = root / "candidate"
    record = json.loads((source / "ledger.json").read_text())["runs"][args.run_id]
    pins = record["pins"]
    model = pins["model"]
    check(
        dict(inputs, model=model) == pins
        and model["version"] == args.model_version
        and model["name"] == os.environ["RISK_MODEL_NAME"],
        "Publication changed",
    )
    cache = Path(os.environ["RISK_CACHE"]) / digest(pins)
    check_proof(
        record,
        json.loads((cache / "parity.json").read_text()),
        json.loads((cache / "report.json").read_text()),
    )
    key = digest([args.run_id, args.run_date, args.model_version])
    original = source / "attempts" / key
    folder = root / "attempts" / key
    attempt = json.loads((original / "attempt.json").read_text())
    check(
        json.loads((original / "model.json").read_text()) == model
        and attempt["status"] == "COMPLETED"
        and attempt["publication_id"] == record["publication_id"],
        "Model or attempt drift",
    )
    check(
        sha(original / "bundle.json") == sha(cache / "bundle.json") == model["sha256"],
        "Artifact changed",
    )
    check(
        reconcile(json.loads((original / "payload.json").read_text()), pins) == record["evidence"],
        "Candidate content changed",
    )
    if not args.verify:
        worker("release_check", original)
        folder.mkdir(parents=True, exist_ok=True)
        for name in ("model.json", "bundle.json", "payload.json"):
            tmp = folder / (name + ".tmp")
            shutil.copyfile(original / name, tmp)
            tmp.replace(folder / name)
    return original
