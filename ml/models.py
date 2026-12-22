"""Train-only preprocessing, clean estimators and sigmoid calibration."""

import lightgbm as lgb
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

from ml.common import PROTOCOL as P
from ml.common import require
from ml.features import CATEGORIES, COLUMNS, CONTRACT, validate
from ml.inference import design, transform


def fit(x, y, algorithm, seed, columns=None, *, leak=False):
    validate(x[COLUMNS] if leak else x)
    names = columns or COLUMNS
    require(
        set(names) <= set(COLUMNS) or (leak and names == COLUMNS + ["observed_return_7d"]),
        "Disallowed feature",
    )
    cats = {k: sorted(x[k].unique().tolist()) for k in CATEGORIES}
    codec = dict(
        columns=names, categories=cats, expanded=[k for k in names for _ in cats.get(k, [0])]
    )
    scaler = StandardScaler().fit(design(x, codec))
    codec.update(mean=scaler.mean_.tolist(), scale=scaler.scale_.tolist())
    z = transform(x, codec)
    bundle = dict(
        algorithm=algorithm,
        seed=seed,
        codec=codec,
        contract=CONTRACT,
        calibration=[1, 0],
        tiers=P["tiers"],
        decision=P["decision"],
    )
    if algorithm == "logistic":
        clf = LogisticRegression(random_state=seed, max_iter=1000).fit(z, y)
        bundle.update(weights=clf.coef_[0].tolist(), bias=float(clf.intercept_[0]))
    else:
        clf = lgb.LGBMClassifier(
            **P["tree"],
            random_state=seed,
            n_jobs=1,
            verbosity=-1,
            deterministic=True,
            force_col_wise=True,
            subsample=0.9,
            subsample_freq=1,
        ).fit(z, y)
        bundle.update(tree=clf.booster_.model_to_string())
    return bundle


def sigmoid(margin, y):
    clf = LogisticRegression().fit(np.asarray(margin).reshape(-1, 1), y)
    require(clf.coef_[0, 0] > 0, "Non-monotone calibrator")
    return [float(clf.coef_[0, 0]), float(clf.intercept_[0])]
