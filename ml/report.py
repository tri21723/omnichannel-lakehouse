"""Read a versioned report without importing MLflow or contacting a service."""

import argparse
import json
import sys

from ml.common import require, root, sha


def cached(version=None):
    pointer = json.loads((root() / "candidate.json").read_text())
    version = str(version or pointer["version"])
    require(version.isdecimal(), "Expected numeric version")
    dest = root() / "versions" / version
    if version == pointer["version"]:
        require(sha(dest / "report.json") == pointer["report_sha256"], "Cached report changed")
    report = json.loads((dest / "report.json").read_text())
    decision = json.loads((dest / "decision.json").read_text())
    require(
        report["version"] == version and report["run_id"] == decision["run_id"], "Version mismatch"
    )
    return dict(report=report, decision=decision)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", type=int)
    result = cached(parser.parse_args().version)
    json.dump(result, sys.stdout, ensure_ascii=False, sort_keys=True)
    sys.stdout.write("\n")
