# ADR-0019 — Return risk scoring and merchant application

Accepted for M0 on 2026-12-22. [Implementation plan](../return-risk-app-plan.md) · [Data model and migration](../data-model.md#return-risk-contract-m0)

## Scope and deployment

Predict at order time whether an order will have a return within 14 days. M0 defines contracts only.
M1 introduces an isolated ML fixture. M2 will own training, evaluation, feature validation and shared
inference in `ml/`. M3 adds `spark/jobs/dp5_return_risk/` and shared publication code in `spark/lib/`.
M4 serves a read-only FastAPI UI from `app/`. M5 adds orchestration and governance.
Obtain AGENTS §9 approval before creating those top-level directories or introducing new heavy
dependencies or services. Existing batch_daily, DP4, Gold, streaming and CDC remain independent.

Reserve loopback ports 5000 (MLflow, profile ml) and 8086 (risk-app, profile app).
Use 512 MiB for MLflow, 128 MiB for its one-shot bootstrap and 384 MiB for the app as initial
limits. Require health probes and measure full profile peak RAM before release. No separate online
feature store. PostgreSQL serves committed results without Spark, Trino or MLflow. Simulation needs
the matching cached model or access to its artifact. Run DataHub separately.

## Direct dependencies

[Direct pins](../../docker/requirements-return-risk.txt) selected 2026-12-22 using PyPI upload dates
and Requires-Python. All releases exceed the 14-day minimum. Follow [ADR-0001](0001-versions.md).

| Package | Release | Minimum Python | Intended use |
| --- | --- | --- | --- |
| [MLflow 3.18.0](https://pypi.org/project/mlflow/3.18.0/) | 2026-11-03 | 3.10 | Tracking, registry and artifact proxy |
| [LightGBM 4.7.0](https://pypi.org/project/lightgbm/4.7.0/) | 2026-07-18 | 3.10 | CPU classifier and native pred_contrib |
| [scikit-learn 1.9.1](https://pypi.org/project/scikit-learn/1.9.1/) | 2026-09-10 | 3.11 | Baseline, calibration, metrics |
| [FastAPI 0.165.2](https://pypi.org/project/fastapi/0.165.2/) | 2026-12-05 | 3.11 | HTTP API |
| [Uvicorn 0.56.0](https://pypi.org/project/uvicorn/0.56.0/) | 2026-12-07 | 3.11 | ASGI process |

`make check-risk-pins` resolved binary wheels together on CPython 3.11.11 Linux amd64.
This dry run checks dependency metadata only. Lock transitive packages per image and test native
libraries, PostgreSQL and S3 drivers, model round-trip and predictions before enabling services.
Keep these pins out of Spark, Airflow and developer requirements. Use native contributions on the
uncalibrated margin, excluding bias. No separate SHAP package in MVP.

## Time and model lifecycle

- Use UTC. For order date D, feature day is D−1 and the exclusive cutoff is D at midnight.
  Fail on a missing partition. Use cold-start defaults only for missing entity history in a valid
  partition. D1 belongs to warm-up. No D1 training or prediction rows are required.
- Keep ADR-0010 endpoint semantics. A return at order_ts + 14 days counts if visible before
  the label cutoff. Require the entire horizon to end strictly before that cutoff.
  Use the [120-day protocol](../return-risk-app-plan.md#data) with train labels through March 12,
  validation/calibration through April 2 and test through April 30, 2026. Keep the two 14-day
  gaps. Benchmark 7/30/60/120 days before deciding DP3 chunk size. Keep all fixture dates
  configurable. Any shorter protocol must preserve label availability and a separate final test.
- M2B selects on validation across fixed seeds, calibrates on a separate slice, records thresholds
  before the final test and registers a candidate. ROC-AUC 0.72 is provisional. Require a Brier
  improvement over train prevalence and a recorded top-K business gate. Exclude E3/E4 from promotion.
  M3 and M4 use the explicit candidate version in isolation for batch and API parity. Compare input
  vectors, then scores before rounding (absolute difference below 1e-6). Only after passing both
  paths may the release promote champion and publish active results. Never fit on final test.
- Resolve champion once per new production attempt. Persist exact model version, artifact SHA-256,
  feature and decision policies, training and scoring pins separately. Reuse them on recovery.
  Simulation follows the version in the selected export even after an alias change.

## Publication and access

Use the [M0 row contract](../data-model.md#return-risk-contract-m0). DP5 runs under the shared
driver lock and Airflow spark_driver pool. Prepare a durable attempt with an immutable publication
ID derived from canonical inputs, excluding timestamps of execution. Require matching DP4 export
date, dataset and Gold publication. Score without reading labels. Use observable facts for state.

1. MERGE the run/date/model scope in Iceberg. Reject conflicting content under an existing key
   unless a correction is explicitly versioned. Compare hashes before writing. Preserve historical
   snapshots and record the output snapshot. Reconcile an interrupted commit by publication ID.
2. In one JDBC transaction lock DP4 export_state, verify the pin again, replace the active run
   in child-first delete and parent-first insert order, reconcile hashes, counts and per-currency
   totals, then commit. PostgreSQL risk_export_state is authoritative for serving. A failed
   transaction leaves the previous publication intact.
3. Verify both stores and atomically mirror the completed ledger and archive under RISK_SCORING_ROOT.
   Rebuild a missing mirror from committed state. Stop on mismatched pins. DataHub reads completed
   ledgers only. API reads use a consistent transaction and hide stale risk data after DP4 advances.

Reuse mlflow as owner of its database only. Reserve mlflow_local for the mlflow bucket only.
The app uses app_ro with CONNECT on sources, USAGE on warehouse and SELECT on approved serving
tables only. No Walmart, Bronze, write or direct object-store access. Existing trino_ro default
grants cover new tables created by spark_writer. Never put credentials, raw names, emails or
unreviewed payloads in vectors, manifests or artifacts. Role creation and grants for app_ro
belong to M4. Use the settings in [.env.example](../../.env.example).
