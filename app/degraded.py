"""Exercise unavailable model, stale DP4 and mismatched dataset without modifying storage."""

import sys
from unittest.mock import patch

from fastapi import HTTPException

from app.routers import overview, risk
from app.services import scoring, store


def main(run):
    row = risk.queue(run)["items"][0]
    request = risk.Scenario(run_id=run, channel=row["channel"], order_id=row["order_id"])
    with patch.object(scoring, "available", return_value=False):
        assert risk.detail(run, row["channel"], row["order_id"])["features"]
        assert overview.summary(run)["total"]
        try:
            risk.simulate(request)
        except HTTPException as exc:
            assert exc.status_code == 503
        else:
            raise AssertionError("Missing model accepted")
    with store.transaction() as cur:
        stale = store.runs(cur)
        stale[run]["gold_publication_id"] = "advanced"
        with patch.object(store, "runs", return_value=stale):
            assert store.context(cur, run, False)[1] is None
            try:
                store.context(cur, run)
            except HTTPException as exc:
                assert exc.status_code == 409
            else:
                raise AssertionError("Stale DP4 accepted")
    print("Unavailable model and stale export checks passed")


if __name__ == "__main__":
    main(sys.argv[1])
