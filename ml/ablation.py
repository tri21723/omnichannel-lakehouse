"""Run E0-E5 on an identical final cohort after policy and candidate freeze."""

import json
import logging

import mlflow
import numpy as np
import pandas as pd
from scipy.special import expit

from ml.common import PROTOCOL as P
from ml.common import require, root, save
from ml.dataset import build, utc
from ml.evaluate import evaluate, gate
from ml.features import COLUMNS, ORDER, vectorize
from ml.inference import Predictor, transform
from ml.models import fit
from ml.registry import register, selected, verify
from ml.train import rule


def leakage(rows):
    # Isolated E4 counterexample. This event is unknown when the order arrives.
    return (utc(rows.first_return_ts) <= rows.order_ts + pd.Timedelta(days=7)).astype(int)


def experiment(rows, decision, model):
    train, test, extra = [rows.loc[rows.split == s] for s in ("train", "test", "immature")]
    stats = model.bundle["medians"]
    xt, xs, xe = [vectorize(sub, stats) for sub in (train, test, extra)]
    algo = model.bundle["algorithm"]
    seed = P["seed"]
    sel = decision["selection"]
    b1 = fit(xt, train.is_returned, algo, seed, ORDER)
    contaminated = pd.concat([xt, xe])
    y3 = pd.concat([train.is_returned, extra.is_returned.fillna(0)])
    b3 = fit(contaminated, y3, algo, seed)
    leaked = xt.assign(observed_return_7d=leakage(train))
    b4 = fit(leaked, train.is_returned, algo, seed, COLUMNS + ["observed_return_7d"], leak=True)
    leaked_test = xs.assign(observed_return_7d=leakage(test))
    z = transform(leaked_test, b4["codec"])
    if algo == "lightgbm":
        score4 = Predictor(b4).tree.predict(z, num_threads=1)
    else:
        score4 = expit(z @ b4["weights"] + b4["bias"])
    scores = {
        "prevalence": np.full(len(test), sel["baseline"]),
        "random": np.random.default_rng(seed).random(len(test)),
        "E0": rule(xs, sel["rule_qty"]),
        "E1": Predictor(b1).score(xs),
        "E2": expit(model.margin(xs)),
        "E3": Predictor(b3).score(xs),
        "E4": score4,
        "E5": model.score(xs),
    }
    results = {k: evaluate(test, v) for k, v in scores.items()}
    return dict(
        results=results,
        run_id=decision["run_id"],
        experiment="E5",
        protocol=P["version"],
        algorithm=algo,
        seed=seed,
        contaminated_train=dict(n=len(y3), prevalence=float(y3.mean())),
        leakage="observed_return_7d: first_return_ts within seven days, bounded by split cutoff",
        quality_passed=gate(results["E5"], results["prevalence"]),
    )


def main():
    folder, decision, model = selected()
    pointer = root() / "candidate.json"
    if pointer.exists() and json.loads(pointer.read_text())["run_id"] == decision["run_id"]:
        verify()
        return
    rows, manifest = build()
    require(manifest == decision["manifest"], "Cannot evaluate with different inputs")
    path = folder / "final.json"
    if path.exists():
        report = json.loads(path.read_text())
    else:
        report = experiment(rows, decision, model)
        save(path, report)
    client = mlflow.MlflowClient()
    for name, m in report["results"].items():
        for key in ("roc_auc", "pr_auc", "brier", "ece"):
            client.log_metric(decision["run_id"], f"{name}_{key}", m[key])
    version = register(decision, model, report, rows)
    logging.info(
        json.dumps(
            dict(
                event="candidate_registered",
                version=version,
                run_id=decision["run_id"],
                quality_passed=report["quality_passed"],
            )
        )
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
