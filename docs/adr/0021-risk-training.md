# ADR-0021 ? Local return-risk training

Accepted 2026-12-22 for M2. Implements [ADR-0019](0019-return-risk-mlops-and-app.md)
with approval for the ml directory, images, packages and profile.

## Inputs

A Spark driver under the shared lock reads the M1B verified archives and reconciles
snapshot content against the ledgers. It materializes six column projections under a
content-addressed directory on the risk-inputs volume. Publication uses a rename and
an atomic pointer. The trainer mounts this volume read-only and validates checksums,
table/date pins, policies, cutoffs, cohort sizes and join cardinality. The JSONL files
include surrogate keys only for joins. No customer dimension or raw source is exported.
The M1 fixture has one item per order and immutable product category. Reject fan-out.
Do not generalize this join to changing dimensions or multi-item orders.

The contract lists inputs in model order. Counts and empirical rates default to zero,
ratios to typical spend default to one, and missing categorical values to UNKNOWN.
Customer cold means no lifetime order. Product cold means no order in the last 30 days,
the history available in DP3. A missing channel partition fails instead of defaulting.
A new category has all-zero indicators before standardization. Historical dimensions
are dense, so the cold flags depend on activity, not future dimension membership.

## Selection and artifacts

The versioned protocol fixes seed 42, K=20, and tiers at 0.15 and 0.25. Compare
logistic regression and LightGBM by mean validation ROC-AUC for seeds 42, 73 and 101.
The deployment seed stays fixed. Fit normalization and channel/currency medians on
train, then sigmoid calibration on D76 through D78. Reuse the uncalibrated model
and preprocessing in E2 and E5. Require test ROC-AUC at least 0.72, strictly better
Brier than constant train prevalence, and daily-budget pooled lift at least 1.25.
Candidate registration is independent of release. A failed gate must remain visible.
Never promote on this dataset alone. M3 and M4 parity remain mandatory.

A portable JSON bundle stores preprocessing, feature schema, calibration, policy,
and either linear coefficients or LightGBM model text. The MLflow model wraps the
same predictor. Coefficients and tree contributions explain the raw margin only.
Version reports are copied to a separate local volume so a future read-only app
can serve results without a tracking server.

## Local isolation

MLflow uses the existing dedicated PostgreSQL database and proxies artifacts to its
own MinIO bucket. Disable server job execution and use one worker to stay within
512 MiB. A one-shot trainer has 1536 MiB and one numerical thread. No ML packages
are installed in Spark or Airflow. The Linux amd64 wheel lock is specific to CPython
3.11. Use the loopback-only server on a trusted development host.
