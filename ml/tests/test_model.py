import unittest

import numpy as np
import pandas as pd

from ml.evaluate import ranking
from ml.features import CATEGORIES, COLUMNS
from ml.inference import Predictor
from ml.models import fit


class ModelTests(unittest.TestCase):
    def test_small_day_and_currency(self):
        rows = pd.DataFrame(
            dict(
                date=["a", "a", "b"],
                order_key=["2", "1", "3"],
                score=[1, 1, 0],
                is_returned=[0, 1, 0],
                currency=["USD", "VND", "USD"],
                refund_amount=[0, 123000, 0],
            )
        )
        m = ranking(rows, 1)
        self.assertEqual((m["hits"], m["selected"]), (1, 2))
        self.assertIsNone(m["refund"]["USD"]["ratio"])
        self.assertEqual(m["refund"]["VND"]["ratio"], 1.0)
        self.assertEqual(ranking(rows, 20)["selected"], 3)
        self.assertIsNone(ranking(rows.loc[rows.date == "b"], 1)["lift"])

    def test_future_and_explanations(self):
        x = pd.DataFrame({k: ["x"] * 200 if k in CATEGORIES else [0, 1] * 100 for k in COLUMNS})
        for algorithm in ("logistic", "lightgbm"):
            model = Predictor(fit(x, np.array([0, 1] * 100), algorithm, 42))
            old = x.head(4)
            future = x.tail(8).assign(category="unseen")
            expected = model.score(old)
            actual = model.score(pd.concat([old, future]))
            np.testing.assert_allclose(expected, actual[:4], atol=1e-12)
            for row in model.explain(old):
                self.assertLessEqual(len(row["reasons"]), 3)
                for r in row["reasons"]:
                    self.assertGreater(r["raw_contribution"], 0)
                    self.assertIn(r["feature"], COLUMNS)
            with self.assertRaises(ValueError):
                model.score(old.assign(status="returned"))
