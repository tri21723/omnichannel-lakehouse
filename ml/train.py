"""Select on validation and freeze an immutable calibrated candidate before the final test."""

import json
import logging
import os
import platform
from importlib.metadata import distributions, version

import mlflow
import numpy as np

from ml.common import HOME, require, root, save, sha
from ml.common import PROTOCOL as P
from ml.dataset import build
from ml.evaluate import metrics
from ml.features import CONTRACT, medians, vectorize
from ml.inference import Predictor
from ml.models import fit, sigmoid


def rule(x, threshold):
    return np.clip(
        0.06
        + 0.42 * x.product_return_rate_30d
        + 0.32 * x.customer_return_rate_30d
        + 0.08 * (x.total_qty >= threshold),
        0,
        1,
    ).to_numpy()


def choose(rows):
    train, val, cal = [rows.loc[rows.split == s] for s in ("train", "validation", "calibration")]
    stats = medians(train)
    xt, xv, xc = [vectorize(sub, stats) for sub in (train, val, cal)]
    results = {}
    for algorithm in ("logistic", "lightgbm"):
        runs = {}
        for seed in P["seeds"]:
            model = Predictor(fit(xt, train.is_returned, algorithm, seed))
            runs[str(seed)] = metrics(val, model.score(xv))
        results[algorithm] = runs

    def criterion(algo):
        return np.mean([m["roc_auc"] for m in results[algo].values()])

    selected = max(results, key=criterion)
    bundle = fit(xt, train.is_returned, selected, P["seed"])
    bundle["medians"] = stats
    bundle["calibration"] = sigmoid(Predictor(bundle).margin(xc), cal.is_returned)
    threshold = max((2, 3, 4), key=lambda q: metrics(val, rule(xv, q))["ranking"]["hits"])
    return bundle, dict(
        validation=results,
        algorithm=selected,
        rule_qty=threshold,
        baseline=float(train.is_returned.mean()),
        calibration=bundle["calibration"],
        selection="mean validation ROC-AUC; fixed deployment seed",
    )


def train():
    require(int(os.environ["RISK_HORIZON_DAYS"]) == P["horizon"], "Horizon mismatch")
    rows, manifest = build()
    bundle, selection = choose(rows.loc[rows.split.isin(["train", "validation", "calibration"])])
    mlflow.set_experiment("return-risk")
    with mlflow.start_run(run_name="clean-E5") as run:
        rid = run.info.run_id
        folder = root() / "runs" / rid
        folder.mkdir(parents=True)
        artifact = folder / "bundle.json"
        save(artifact, bundle)
        decision = dict(
            run_id=rid,
            git=os.environ["RISK_GIT_COMMIT"],
            manifest=manifest,
            contract=CONTRACT,
            selection=selection,
            sha256=sha(artifact),
            python=platform.python_version(),
            environment={d.name: d.version for d in distributions()},
        )
        save(folder / "decision.json", decision)
        meta = manifest["source"]["identity"]
        mlflow.log_params(
            dict(
                seed=P["seed"],
                k=P["k"],
                protocol=P["version"],
                dataset=P["run_id"],
                gold=meta["gold"],
                dp3=meta["dp3"],
                git=decision["git"],
                algorithm=bundle["algorithm"],
                features=CONTRACT["version"],
                sha256=sha(artifact),
            )
        )
        for algo, results in selection["validation"].items():
            for seed, m in results.items():
                mlflow.log_metric(f"validation_auc_{algo}_{seed}", m["roc_auc"])
        mlflow.log_artifact(str(folder / "decision.json"))
        example = vectorize(rows.loc[rows.split == "train"].head(4), bundle["medians"])
        prediction = Predictor(bundle).score(example)
        mlflow.pyfunc.save_model(
            str(folder / "model"),
            loader_module="ml.loader",
            data_path=str(artifact),
            code_paths=[str(HOME)],
            signature=mlflow.models.infer_signature(example, prediction),
            pip_requirements=[
                f"{k}=={version(k)}"
                for k in ("mlflow", "lightgbm", "numpy", "pandas", "scipy", "PyYAML")
            ],
        )
        mlflow.log_artifacts(str(folder / "model"), "model")
        mlflow.log_artifact(str(artifact))
    save(root() / "selected.json", dict(run_id=rid, decision=sha(folder / "decision.json")))
    logging.info(json.dumps(dict(event="candidate_frozen", run_id=rid, model=bundle["algorithm"])))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    train()
