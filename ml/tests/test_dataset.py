import unittest

import pandas as pd

from ml.common import PROTOCOL as P
from ml.dataset import (
    CUSTOMER,
    KEY,
    LABEL,
    PRODUCT,
    TABLES,
    attach_labels,
    day,
    join_history,
    validate_pins,
)
from ml.features import medians, validate, vectorize


class DatasetTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(
            _dataset_run_id="a",
            channel="amazon",
            customer_key="c",
            order_key="o",
            as_of_date="2026-01-30",
            order_ts=pd.Timestamp("2026-01-31", tz="UTC"),
        )
        self.history = dict(
            **{k: self.row[k] for k in KEY + ["customer_key", "as_of_date"]},
            as_of_ts=self.row["order_ts"],
            orders_30d=1,
        )

    def test_future_and_fanout(self):
        rows = pd.DataFrame([self.row])
        h = self.history
        future = dict(h, as_of_date="2026-01-31", orders_30d=12)
        current = join_history(rows, pd.DataFrame([h]), "customer")
        pd.testing.assert_frame_equal(
            current, join_history(rows, pd.DataFrame([h, future]), "customer")
        )
        for bad in (
            [h, h],
            [future],
            [dict(h, as_of_ts=h["as_of_ts"] + pd.Timedelta(seconds=1))],
            [dict(h, _dataset_run_id="other")],
        ):
            with self.assertRaises(ValueError):
                join_history(rows, pd.DataFrame(bad), "customer")
        cold = join_history(rows, pd.DataFrame([dict(h, customer_key="new")]), "customer")
        self.assertTrue(cold.customer_orders_30d.isna().all())

    def test_censoring(self):
        rows = pd.DataFrame([self.row])
        cutoff = pd.Timestamp("2026-02-15", tz="UTC")
        label = dict(
            _dataset_run_id="a",
            channel="amazon",
            order_key="o",
            as_of_date="2026-02-14",
            as_of_ts=cutoff,
            horizon_days=14,
            is_mature=True,
            is_returned=1,
            first_return_ts="2026-02-14T00:00:00Z",
        )
        attach_labels(rows, pd.DataFrame([label]), "train", "2026-02-14")
        rows["order_ts"] = pd.Timestamp("2026-01-31T23:59:59Z")
        attach_labels(rows, pd.DataFrame([label]), "train", "2026-02-14")
        rows["order_ts"] = pd.Timestamp("2026-02-01T00:00:00Z")
        with self.assertRaises(ValueError):
            attach_labels(rows, pd.DataFrame([label]), "train", "2026-02-14")
        for bad in ([label, label], [dict(label, horizon_days=15)], [dict(label, is_mature=False)]):
            with self.assertRaises(ValueError):
                attach_labels(pd.DataFrame([self.row]), pd.DataFrame(bad), "train", "2026-02-14")

    def test_no_history_and_no_leak(self):
        row = dict(
            self.row,
            currency="USD",
            net_amount=0,
            gross_amount=0,
            discount_amount=0,
            customer_aov_30d=None,
            customer_lifetime_order_count=None,
            total_qty=1,
            category="unknown",
            fulfillment_type="merchant",
            split="train",
        )
        from ml.features import COLUMNS

        for k in COLUMNS:
            if k.startswith(("customer_", "product_")):
                row[k] = float("nan")
        row["customer_aov_30d"] = float("nan")
        frame = pd.DataFrame([row])
        stats = medians(frame)
        vec = vectorize(frame, stats)
        self.assertEqual(vec.loc[0, "customer_cold"], 1)
        self.assertEqual(vec.loc[0, "product_cold"], 1)
        self.assertEqual(vec.loc[0, "aov_ratio"], 1)
        self.assertEqual(vec.loc[0, "discount_ratio"], 0)
        for name in ("order_id", "email", "status", "is_returned", "latent", "customer_key"):
            with self.assertRaises(ValueError):
                validate(vec.assign(**{name: 1}))
            pd.testing.assert_frame_equal(vec, vectorize(frame.assign(**{name: 1}), stats))
        with self.assertRaises(ValueError):
            medians(frame.assign(split="test"))

    def test_pins(self):
        meta = dict(run_id=P["run_id"], gold="g", provenance={})
        for name in (CUSTOMER, PRODUCT, LABEL):
            expected = dict(policy=P["feature_policy"], gold_publication_id="g")
            days = range(1, 121)
            if name == LABEL:
                expected.update(policy=P["label_policy"], horizon_days=14)
                days = (71, 92, 120)
            meta["provenance"]["lh.gold." + name] = {day(n): expected.copy() for n in days}
        manifest = dict(identity=meta, tables={k: dict(snapshot=1, rows=1) for k in TABLES})
        validate_pins(manifest)
        meta["provenance"]["lh.gold." + LABEL][day(71)]["gold_publication_id"] = "other"
        with self.assertRaises(ValueError):
            validate_pins(manifest)

    def test_legacy_45_day_calendar(self):
        stamps = pd.date_range("2026-01-01", periods=45, tz="UTC").repeat(300)
        rows = pd.DataFrame(
            {
                "order_key": range(len(stamps)),
                "order_ts": stamps,
                "channel": "amazon",
                "_dataset_run_id": "legacy",
            }
        )
        cutoff = pd.Timestamp("2026-02-15", tz="UTC")
        mature = rows.order_ts < pd.Timestamp("2026-02-01", tz="UTC")
        labels = rows.drop(columns="order_ts").assign(
            as_of_date="2026-02-14",
            as_of_ts=cutoff,
            is_mature=mature,
            horizon_days=14,
            is_returned=mature.where(mature).map({True: 0}),
            first_return_ts=None,
        )
        self.assertEqual(len(attach_labels(rows[mature], labels, "train", "2026-02-14")), 9300)
        censored = attach_labels(rows[~mature], labels, "immature", "2026-02-14")
        self.assertEqual(censored.is_returned.isna().sum(), 4200)
