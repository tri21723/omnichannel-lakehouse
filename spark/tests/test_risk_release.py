"""M4 cannot promote partial, stale, contaminated, or unverified results."""

import pytest

from spark.lib.return_risk import digest
from spark.lib.risk_release import check_proof


def inputs():
    report = dict(verified=True, quality_passed=True, experiment="E5", version="1", run_id="e5")
    model = dict(sha256="abc", report_hash=digest(report), version="1", run_id="e5")
    pins = dict(orders=6000, model=model)
    record = dict(status="completed", pins=pins, publication_id=digest(pins))
    proof = dict(publication=digest(pins), artifact="abc", orders=6000, http=50, max_delta=0)
    return record, proof, report


@pytest.mark.parametrize(
    "change",
    [
        {"max_delta": 1e-6},
        {"max_delta": float("nan")},
        {"http": 0},
        {"orders": 5999},
        {"publication": "stale"},
        {"artifact": "other"},
    ],
)
def test_release_parity_gate(change):
    record, proof, report = inputs()
    check_proof(record, proof, report)
    with pytest.raises(ValueError, match="parity"):
        check_proof(record, {**proof, **change}, report)


@pytest.mark.parametrize(
    "change",
    [{"verified": False}, {"quality_passed": False}, {"experiment": "E4"}, {"run_id": "other"}],
)
def test_bad_experiment_even_when_pins_match(change):
    record, proof, report = inputs()
    report.update(change)
    record["pins"]["model"]["report_hash"] = digest(report)
    record["publication_id"] = proof["publication"] = digest(record["pins"])
    with pytest.raises(ValueError, match="E5"):
        check_proof(record, proof, report)
