SHELL := /bin/sh
.DEFAULT_GOAL := help
PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
COMPOSE := docker compose --env-file .env -f docker/compose.core.yml --profile core

.PHONY: help setup env lint format test check up-core up-batch up-orch up-query up-stream up-cdc up-gov down gen-batch gen-load gen-stream spark-submit e2e logs
help: ## Show available commands
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Create virtualenv and install pinned development tools
	$(PYTHON) -m venv $(VENV)
	$(BIN)/python -m pip install -r requirements-dev.txt

env: ## Generate local credentials; preserve an existing .env
	$(PYTHON) docker/core/env.py

lint: ## Check Python, YAML and SQL
	$(BIN)/ruff check .
	$(BIN)/black --check .
	$(BIN)/yamllint docker/compose.app.yml docker/compose.app-tools.yml docker/compose.dp5.yml docker/compose.ml.yml ml/contracts/features.yaml generators/fixtures/ml.yaml docker/compose.ml-bronze-test.yml
	$(BIN)/yamllint .github .pre-commit-config.yaml .yamllint.yml generators/config.yaml generators/stream.yaml generators/fixtures/stream-small.yaml generators/fixtures/stream-bench.yaml generators/cdc.yaml docker/compose.core.yml docker/compose.batch.yml docker/compose.bronze-test.yml docker/compose.orchestration.yml docker/compose.query.yml docker/compose.stream.yml docker/compose.cdc.yml docker/compose.governance.yml
	for script in docker/ml/*.sh docker/core/*.sh docker/batch/*.sh; do sh -n "$$script" || exit; done
	for script in docker/stream/*.sh docker/cdc/*.sh docker/governance/*.sh; do bash -n "$$script" || exit; done
	$(BIN)/sqlfluff lint sql
	cd sql/trino && ../../$(BIN)/sqlfluff lint .

format: ## Format Python source
	$(BIN)/black .
	$(BIN)/ruff check --fix .

test: ## Run unit tests; use smoke-core for runtime integration
	$(BIN)/python -m pytest

check: lint test ## Run lint and unit tests

.PHONY: build-ml-bronze-minio test-ml-bronze
ML_DAYS ?= 1
ML_BRONZE_SCOPE ?= all
test-ml-bronze: build-ml-bronze-minio ## Replay all five channels plus Walmart JDBC on isolated ML data
	ML_DAYS=$(ML_DAYS) ML_BRONZE_SCOPE=$(ML_BRONZE_SCOPE) sh docker/batch/ml-bronze.sh

build-ml-bronze-minio:
	docker build -f docker/images/Dockerfile.minio --target server -t omnichannel/ml-bronze-minio:m1a .

.PHONY: lock-ml check-risk-pins test-risk-ddl
lock-ml: ## Resolve the isolated ML image on Linux amd64
	@set -e; { grep -E '^(mlflow|lightgbm|scikit-learn)==' docker/requirements-return-risk.txt; echo boto3; echo psycopg2-binary; } | \
	docker run --rm -i python:3.11.11-slim-bookworm sh -ec \
	'cat >/tmp/direct; pip install --quiet --disable-pip-version-check --ignore-installed --dry-run --only-binary=:all: --report - -r /tmp/direct' | \
	$(PYTHON) docker/ml/lock.py >docker/ml/requirements.tmp; mv docker/ml/requirements.tmp docker/ml/requirements.lock

check-risk-pins: ## Resolve M0 pins on Python 3.11 without installing ML packages
	docker run --rm -i python:3.11.11-slim-bookworm sh -ec \
		'cat >/tmp/requirements.txt; python -m pip install --dry-run --only-binary=:all: --no-cache-dir -r /tmp/requirements.txt' \
		< docker/requirements-return-risk.txt

test-risk-ddl: ## Verify fresh and upgraded risk schemas on isolated PostgreSQL
	sh docker/batch/test-risk-ddl.sh

.PHONY: test-risk-iceberg
test-risk-iceberg: ## Exercise Gold migration in an isolated Spark local catalog
	docker build -f docker/images/Dockerfile.spark -t omnichannel/risk-ddl:3.5.5-iceberg1.9.2 .
	docker run --rm -i --network none --hostname localhost --memory=2g --cpus=2 \
		omnichannel/risk-ddl:3.5.5-iceberg1.9.2 \
		python - < docker/batch/test_risk_iceberg.py


.PHONY: config-core pull-core init-core smoke-core restart-core status-core
config-core: ## Validate Compose without printing secrets
	$(COMPOSE) config --quiet

pull-core: config-core ## Pull pinned PostgreSQL image
	$(COMPOSE) pull postgres postgres-init

up-core: config-core build-core ## Start core services and bootstrap roles/buckets
	$(COMPOSE) up -d --wait postgres minio
	$(MAKE) init-core

init-core: ## Reconcile databases, roles, buckets and policies (services must be healthy)
	$(COMPOSE) run --rm --no-deps postgres-init
	$(COMPOSE) run --rm --no-deps minio-init

smoke-core: ## Check SQL/S3 access, denied operations and bootstrap state
	$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh postgres-init /bootstrap/postgres-smoke.sh
	$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh minio-init /bootstrap/minio-smoke.sh

restart-core: ## Restart core services while preserving named volumes
	$(COMPOSE) restart postgres minio
	$(COMPOSE) up -d --wait postgres minio

status-core: ## Show core service status
	$(COMPOSE) ps -a

down: ## Stop all configured profiles without deleting volumes
	$(ALL_PROFILES) down

logs: ## Follow logs; optionally SVC=postgres, minio, spark-master, airflow or trino
	$(ALL_PROFILES) logs --tail=100 -f $(SVC)

.PHONY: format-sql
format-sql: ## Format PostgreSQL DDL and smoke assertions
	$(BIN)/sqlfluff fix sql

.PHONY: verify-persistence-core
verify-persistence-core: ## Verify smoke markers after restart; does not rewrite them
	$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh minio-init /bootstrap/minio-smoke.sh verify
	$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh postgres-init /bootstrap/postgres-smoke.sh verify

.PHONY: build-core
build-core: ## Build MinIO server/client from pinned upstream source releases
	$(COMPOSE) build minio minio-init

GEN_ARGS ?=
GEN := $(COMPOSE) --profile batch run --rm --no-deps generator
.PHONY: build-generator gen-batch gen-load gen-sources verify-sources gen-local
build-generator: ## Build the pinned Python 3.11 generator image
	$(COMPOSE) --profile batch build generator

gen-local: ## Generate local files only (GEN_ARGS supports CLI overrides)
	$(BIN)/python -m generators batch $(GEN_ARGS)

gen-batch: ## Generate/upload five-channel batch JSONL and manifest
	$(GEN) batch --output /data --upload $(GEN_ARGS)

gen-load: ## Load Walmart from the same exported dataset
	$(GEN) load --output /data $(GEN_ARGS)

gen-sources: ## One command for S3 batch + Walmart relational load
	$(GEN) sources --output /data $(GEN_ARGS)

verify-sources: ## Reconcile local/S3 bytes and SQL rows without rewriting data
	$(GEN) verify --output /data --remote --database $(GEN_ARGS)

# Every Spark driver (make or Airflow) takes the shared lock in /runtime (ADR-0013 §3).
DRIVER_LOCK := python -m spark.lib.driver_lock --
ML_RUN = $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK)
.PHONY: ml-fixture-sources prepare-ml-fixture benchmark-ml-fixture
ml-fixture-sources:
	@set -e; for config in fixtures/bronze config fixtures/orchestration fixtures/ml; do \
		$(MAKE) gen-sources GEN_ARGS="--insert-only --config generators/$$config.yaml"; \
	done

prepare-ml-fixture: ml-fixture-sources ## Bootstrap missing fixtures, publish ML through DP4 and verify all runs
	$(ML_RUN) python -m spark.jobs.prepare_fixture

benchmark-ml-fixture: ml-fixture-sources ## Measure isolated 7/30/60/120 day DP3 calendars on ML Gold
	$(ML_RUN) python -m spark.jobs.prepare_fixture --gold-only
	@set -e; for n in 7 30 60 120; do \
		$(MAKE) ml-fixture-step STEP=benchmark RUN_ID=a357ac39beb97a574d58 RUN_DATE=2026-04-30 SIZE=$$n; \
	done

ML_DRIVER = $(ML_RUN) /opt/spark/bin/spark-submit /app/spark/jobs/ml_fixture.py
.PHONY: ml-fixture-step
ml-fixture-step:
	$(ML_DRIVER) --step $(STEP) --run-id $(RUN_ID) --mode incremental --run-date $(RUN_DATE) $(if $(SIZE),--size $(SIZE))
BATCH := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml --profile core --profile batch
ORCH := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.orchestration.yml --profile core --profile batch --profile orch
QUERY := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.query.yml --profile core --profile batch --profile query
ALL_PROFILES := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.orchestration.yml -f docker/compose.query.yml -f docker/compose.stream.yml -f docker/compose.cdc.yml -f docker/compose.governance.yml --profile core --profile batch --profile orch --profile query --profile stream --profile cdc --profile governance $(if $(shell grep -qs '^MLFLOW_S3_SECRET_KEY=.' .env && echo enabled),-f docker/compose.ml.yml --profile ml)
ORCH_GOV := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.orchestration.yml -f docker/compose.stream.yml -f docker/compose.governance.yml --profile core --profile batch --profile orch --profile stream --profile governance
GOV := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.stream.yml -f docker/compose.governance.yml --profile core --profile batch --profile stream --profile governance
CDC := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.stream.yml -f docker/compose.cdc.yml --profile core --profile stream --profile cdc
STREAM := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.stream.yml --profile core --profile stream
AIRFLOW_EXEC = $(ORCH) exec -T airflow
.PHONY: env-batch config-batch build-batch init-lakehouse smoke-lakehouse verify-lakehouse restart-lakehouse
env-batch: env ## Add missing Phase 3 settings without rotating credentials
	$(PYTHON) docker/batch/env.py
config-batch: ## Validate merged core+batch configuration silently
	$(BATCH) config --quiet
build-batch: ## Build Spark with pinned Iceberg dependencies
	$(BATCH) build spark-master
up-batch: env-batch ## Start core, migrate catalog, bootstrap and start Spark
	$(MAKE) up-core
	$(BATCH) up -d --wait lakekeeper
	$(MAKE) init-lakehouse
	$(BATCH) up -d --wait spark-master spark-worker1 spark-worker2
init-lakehouse: ## Reconcile warehouse and save its UUID
	$(BATCH) run --rm --no-deps lakehouse-init
smoke-lakehouse: ## Exercise Iceberg writes and snapshots
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/smoke.py
verify-lakehouse: ## Read existing fixture without rewriting it
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/smoke.py --verify
restart-lakehouse: ## Restart catalog and Spark; preserve data
	$(BATCH) restart lakekeeper spark-master spark-worker1 spark-worker2
	$(BATCH) up -d --wait lakekeeper spark-master spark-worker1 spark-worker2

.PHONY: spark-submit
BRONZE_ARGS ?=
SILVER_ARGS ?=
GOLD_ARGS ?=
FEATURES_ARGS ?=
LABELS_ARGS ?=
WAREHOUSE_ARGS ?=
spark-submit: ## Submit smoke, dp1_bronze, dp2_silver, dp2_gold, dp3_features, dp3_return_labels or dp4_warehouse
	@case "$(JOB)" in smoke) $(MAKE) smoke-lakehouse ;; dp4_warehouse) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp4_warehouse/main.py $(WAREHOUSE_ARGS) ;; dp3_return_labels) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp3_return_labels/main.py $(LABELS_ARGS) ;; dp3_features) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp3_features/main.py $(FEATURES_ARGS) ;; dp2_gold) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/gold_main.py $(GOLD_ARGS) ;; dp2_silver) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/main.py $(SILVER_ARGS) ;; dp1_bronze) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/main.py $(BRONZE_ARGS) ;; dp1_cdc) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_cdc/main.py $(CDC_ARGS) ;; dp1_cdc_silver) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_cdc/silver.py $(CDC_ARGS) ;; verify_cdc) $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_cdc/verify_cdc.py $(CDC_ARGS) ;; *) echo 'Supported JOB=smoke|dp1_bronze|dp1_cdc|dp1_cdc_silver|dp2_silver|dp2_gold|dp3_features|dp3_return_labels|dp4_warehouse'; exit 2 ;; esac

.PHONY: verify-objects-lakehouse
verify-objects-lakehouse: ## Inspect Iceberg objects and Spark read-only raw permissions
	$(BATCH) run --rm --no-deps --entrypoint /bin/sh minio-init /bootstrap/lakehouse-smoke.sh

.PHONY: verify-runtime
verify-runtime: ## Inspect JVM classpath in the built Spark image
	$(BATCH) run --rm --no-deps spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/runtime.py

.PHONY: test-catalog-failure
test-catalog-failure: ## Wrong catalog path must fail, then existing fixture must still read
	@if $(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/smoke.py --verify --bad-catalog > /tmp/omnichannel-catalog-failure.log 2>&1; then echo 'Expected catalog failure'; exit 1; fi
	@rg -q '404|NotFound' /tmp/omnichannel-catalog-failure.log
	$(MAKE) verify-lakehouse

.PHONY: smoke-bronze verify-bronze integration-bronze
BRONZE_RUN_ID ?= b1e64afaff0176de180a
smoke-bronze: ## Ingest/replay/verify one day Walmart JSONL and JDBC (existing source run)
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/validate.py --run-id $(BRONZE_RUN_ID)
integration-bronze: ## Extended matrix: default dataset 5 JSONL channels/3 dates plus JDBC
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/validate.py --run-id $(BRONZE_RUN_ID) --all-slices
verify-bronze: ## Verify a completed slice; pass selection in BRONZE_ARGS
	$(MAKE) spark-submit JOB=dp1_bronze BRONZE_ARGS='$(BRONZE_ARGS) --verify'

.PHONY: test-bronze-recovery
test-bronze-recovery: ## Test both-worker staging, empty slice, isolation and partial recovery
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/recovery.py --run-id $(BRONZE_RUN_ID)

BRONZE_TEST := docker compose --env-file .env -f docker/compose.core.yml -f docker/compose.batch.yml -f docker/compose.bronze-test.yml --profile core --profile batch
.PHONY: test-bronze-snapshot
test-bronze-snapshot: ## Test concurrent source mutations and broken JDBC connections on owned fixtures
	$(BRONZE_TEST) config --quiet
	$(BRONZE_TEST) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/snapshot_test.py

.PHONY: test-bronze-input
test-bronze-input: ## Test malformed MinIO fixtures and failure paths without changing original sources
	$(BRONZE_TEST) config --quiet
	$(BRONZE_TEST) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/input_test.py

.PHONY: test-bronze-contract
test-bronze-contract: ## Read-only raw drift/duplicate assertions on the default reference dataset
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp1_bronze/contract_test.py --run-id $(BRONZE_RUN_ID)

.PHONY: smoke-silver-input
smoke-silver-input: ## Pin/reconcile five JDBC inputs, replay Bronze and verify old snapshots (small fixture)
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/input_smoke.py --run-id 186ae107d0793d2ee237

.PHONY: env-silver
env-silver: env-batch ## Initialize a persistent random PII HMAC key for local Silver
	$(PYTHON) docker/batch/silver_env.py

.PHONY: smoke-silver-normalize
SILVER_ARGS ?=
smoke-silver-normalize: ## Validate typed Walmart candidates twice without publishing Silver tables
	$(MAKE) spark-submit JOB=dp2_silver SILVER_ARGS='--run-id 186ae107d0793d2ee237 --run-date 2026-01-01 --channel walmart --mode full --validate-only --expect-orders 25 --fail-on-reject'
	$(MAKE) spark-submit JOB=dp2_silver SILVER_ARGS='--run-id 186ae107d0793d2ee237 --run-date 2026-01-01 --channel walmart --mode full --validate-only --expect-orders 25 --fail-on-reject'

.PHONY: test-silver-normalize
test-silver-normalize: ## Verify typed values, total mismatch, parent rejection and accounting in Spark
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/normalization_cases.py

.PHONY: smoke-silver verify-silver
SILVER_RUN_ID ?= 186ae107d0793d2ee237
smoke-silver: ## Publish Walmart first day and replay the same pinned input
	$(MAKE) spark-submit JOB=dp2_silver SILVER_ARGS='--run-id $(SILVER_RUN_ID) --run-date 2026-01-01 --channel walmart --mode full --fail-on-reject'
	$(MAKE) spark-submit JOB=dp2_silver SILVER_ARGS='--run-id $(SILVER_RUN_ID) --run-date 2026-01-01 --channel walmart --mode incremental --fail-on-reject'
verify-silver: ## Verify committed Silver snapshots without publishing
	$(MAKE) spark-submit JOB=dp2_silver SILVER_ARGS='--run-id $(SILVER_RUN_ID) --run-date 2026-01-01 --channel walmart --mode full --verify'

.PHONY: integration-silver integration-silver-reference
integration-silver: ## Five channels x three dates using the small generator fixture
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/integration.py --run-id $(SILVER_RUN_ID) --orders-per-day 25
integration-silver-reference: ## Full default reference dataset: 15000 unique orders
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/integration.py --run-id b1e64afaff0176de180a --orders-per-day 1000

.PHONY: prepare-silver-fixture
prepare-silver-fixture: ## Prepare the small raw/SQL dataset and missing authoritative Bronze completions
	$(MAKE) gen-sources GEN_ARGS='--config generators/fixtures/bronze.yaml'
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/prepare.py --run-id $(SILVER_RUN_ID)

.PHONY: test-silver-recovery
test-silver-recovery: ## Test real source corrections, shared entity retention and failed publication recovery
	$(BRONZE_TEST) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/fixture_test.py

.PHONY: test-silver-dq
test-silver-dq: ## Five-entity DQ, deterministic ties, cross-channel keys and malformed root accounting
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/dq_test.py

.PHONY: reconcile-silver
reconcile-silver: ## Read-only keys and currency/refund reconciliation against pinned authoritative Bronze
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/reference_verify.py --run-id $(SILVER_RUN_ID)

.PHONY: smoke-gold verify-gold integration-gold integration-gold-reference reconcile-gold test-gold-dq test-gold-recovery
GOLD_RUN_ID ?= 186ae107d0793d2ee237
smoke-gold: ## Build/publish Gold star schema on the small fixture (375 orders)
	$(MAKE) spark-submit JOB=dp2_gold GOLD_ARGS='--run-id $(GOLD_RUN_ID) --mode full'
verify-gold: ## Verify committed Gold snapshots without publishing
	$(MAKE) spark-submit JOB=dp2_gold GOLD_ARGS='--run-id $(GOLD_RUN_ID) --verify'
integration-gold: ## Publish both small fixture and default reference datasets into Gold
	$(MAKE) spark-submit JOB=dp2_gold GOLD_ARGS='--run-id 186ae107d0793d2ee237 --mode full'
	$(MAKE) spark-submit JOB=dp2_gold GOLD_ARGS='--run-id b1e64afaff0176de180a --mode full'
	$(MAKE) verify-gold GOLD_RUN_ID=186ae107d0793d2ee237
	$(MAKE) verify-gold GOLD_RUN_ID=b1e64afaff0176de180a
integration-gold-reference: ## Publish and verify default reference dataset into Gold (15000 orders)
	$(MAKE) spark-submit JOB=dp2_gold GOLD_ARGS='--run-id b1e64afaff0176de180a --mode full'
	$(MAKE) verify-gold GOLD_RUN_ID=b1e64afaff0176de180a
reconcile-gold: ## Three-way reconciliation against Silver publication and Bronze totals
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/gold_reconcile.py --run-id $(GOLD_RUN_ID)
test-gold-dq: ## Check surrogate key formats, non-null decimals, item roll-ups and PII guard
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/gold_dq_test.py --run-id $(GOLD_RUN_ID)
test-gold-recovery: ## Verify partial publish failure points and ledger preservation
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp2_silver/gold_recovery_test.py --run-id $(GOLD_RUN_ID)

.PHONY: smoke-features verify-features smoke-labels verify-labels integration-dp3 integration-dp3-reference test-dp3-dq test-dp3-recovery
DP3_RUN_ID ?= 186ae107d0793d2ee237
smoke-features: ## Build/publish daily features on the small fixture
	$(MAKE) spark-submit JOB=dp3_features FEATURES_ARGS='--run-id $(DP3_RUN_ID) --all-dates --mode full'
verify-features: ## Verify committed DP3 feature tables without modifying data
	$(MAKE) spark-submit JOB=dp3_features FEATURES_ARGS='--run-id $(DP3_RUN_ID) --verify'
smoke-labels: ## Build/publish supervised return labels on the small fixture
	$(MAKE) spark-submit JOB=dp3_return_labels LABELS_ARGS='--run-id $(DP3_RUN_ID) --all-dates --horizon-days 14 --mode full'
verify-labels: ## Verify committed DP3 label tables without modifying data
	$(MAKE) spark-submit JOB=dp3_return_labels LABELS_ARGS='--run-id $(DP3_RUN_ID) --verify'
integration-dp3: ## Build and verify features and labels for both small fixture and default reference
	$(MAKE) spark-submit JOB=dp3_features FEATURES_ARGS='--run-id 186ae107d0793d2ee237 --all-dates --mode full'
	$(MAKE) spark-submit JOB=dp3_return_labels LABELS_ARGS='--run-id 186ae107d0793d2ee237 --all-dates --horizon-days 14 --mode full'
	$(MAKE) spark-submit JOB=dp3_features FEATURES_ARGS='--run-id b1e64afaff0176de180a --all-dates --mode full'
	$(MAKE) spark-submit JOB=dp3_return_labels LABELS_ARGS='--run-id b1e64afaff0176de180a --all-dates --horizon-days 14 --mode full'
	$(MAKE) verify-features DP3_RUN_ID=186ae107d0793d2ee237
	$(MAKE) verify-labels DP3_RUN_ID=186ae107d0793d2ee237
	$(MAKE) verify-features DP3_RUN_ID=b1e64afaff0176de180a
	$(MAKE) verify-labels DP3_RUN_ID=b1e64afaff0176de180a
integration-dp3-reference: ## Build and verify features and labels on the default reference dataset (15000 orders)
	$(MAKE) spark-submit JOB=dp3_features FEATURES_ARGS='--run-id b1e64afaff0176de180a --all-dates --mode full'
	$(MAKE) spark-submit JOB=dp3_return_labels LABELS_ARGS='--run-id b1e64afaff0176de180a --all-dates --horizon-days 14 --mode full'
	$(MAKE) verify-features DP3_RUN_ID=b1e64afaff0176de180a
	$(MAKE) verify-labels DP3_RUN_ID=b1e64afaff0176de180a
test-dp3-dq: ## Check surrogate key formats, non-negative metrics, censoring and point-in-time join
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp3_features/dq_test.py --run-id $(DP3_RUN_ID)
test-dp3-recovery: ## Verify partial publish failure points and ledger preservation for DP3
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp3_features/recovery_test.py --run-id $(DP3_RUN_ID)

.PHONY: smoke-warehouse verify-warehouse integration-warehouse integration-warehouse-reference reconcile-warehouse test-warehouse-dq test-warehouse-recovery
WAREHOUSE_RUN_ID ?= 186ae107d0793d2ee237
smoke-warehouse: ## Export 30-day Gold slice to PostgreSQL warehouse.* on the small fixture
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--run-id $(WAREHOUSE_RUN_ID) --mode full'
verify-warehouse: ## Verify committed PostgreSQL warehouse.* ledger and constraints read-only
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--verify'
integration-warehouse: ## Export and verify both small fixture and default reference datasets in warehouse.*
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--run-id 186ae107d0793d2ee237 --mode full'
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--run-id b1e64afaff0176de180a --mode full'
	$(MAKE) verify-warehouse
	$(MAKE) reconcile-warehouse
integration-warehouse-reference: ## Export and verify default reference dataset into warehouse.* (15000 orders)
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--run-id b1e64afaff0176de180a --mode full'
	$(MAKE) spark-submit JOB=dp4_warehouse WAREHOUSE_ARGS='--verify --run-id b1e64afaff0176de180a'
reconcile-warehouse: ## Reconcile Gold Iceberg pinned slices with PostgreSQL warehouse.*
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp4_warehouse/reconcile.py
test-warehouse-dq: ## Verify FK integrity, NUMERIC(18,2) reconciliation, PII guard and trino_ro permissions
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp4_warehouse/dq_test.py --run-id $(WAREHOUSE_RUN_ID)
	$(COMPOSE) run --rm --no-deps --entrypoint /bin/sh postgres-init -c 'export PGUSER=trino_ro PGPASSWORD="$$TRINO_RO_DB_PASSWORD"; psql -X -v ON_ERROR_STOP=1 -d sources -c "SELECT count(*) FROM warehouse.fact_orders" >/dev/null; if psql -X -v ON_ERROR_STOP=1 -d sources -c "DELETE FROM warehouse.fact_orders WHERE false" >/dev/null 2>&1; then echo "ERROR: trino_ro can write warehouse"; exit 1; fi'
test-warehouse-recovery: ## Verify 30-day window pruning, JDBC rollback recovery and dataset isolation
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp4_warehouse/recovery_test.py --run-id $(WAREHOUSE_RUN_ID)

.PHONY: test-review-regressions
test-review-regressions: ## Real Spark regressions for label horizon endpoint and Gold numeric overflow
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/review_regressions.py

.PHONY: test-warehouse-review
test-warehouse-review: ## Test committed DB metadata recovery and full-row corruption detection on owned fixture
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp4_warehouse/review_test.py

.PHONY: benchmark-dataset verify-benchmark-dataset benchmark-preflight benchmark-skew verify-benchmark report-benchmark test-benchmark
SPARK_IMAGE := omnichannel/spark:3.5.5-iceberg1.9.2
BENCH_CONFIG ?= smoke
BENCH_DATASETS ?=
BENCH_ARGS ?=
BENCH_ENV = -e BENCH_COMMIT=$$(git rev-parse HEAD)$$(test -z "$$(git status --porcelain -- spark sql)" || echo -dirty) -e BENCH_IMAGE_ID=$$(docker image inspect --format '{{.Id}}' $(SPARK_IMAGE))
BENCH_RUN = $(BATCH) run --rm --no-deps --name omnichannel-spark-driver $(BENCH_ENV)
benchmark-dataset: ## Build pinned skew datasets from Gold (BENCH_DATASETS=a,b; BENCH_ARGS=--force)
	$(BENCH_RUN) spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/benchmark_skew/dataset.py --datasets '$(BENCH_DATASETS)' $(BENCH_ARGS)
verify-benchmark-dataset: ## Re-check pinned benchmark datasets and ground truth read-only
	$(BENCH_RUN) spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/benchmark_skew/dataset.py --mode verify --datasets '$(BENCH_DATASETS)'
benchmark-preflight: ## Check datasets/disk for BENCH_CONFIG without running trials
	$(BENCH_RUN) --entrypoint python spark-submit /app/spark/jobs/benchmark_skew/run.py --config $(BENCH_CONFIG) --preflight-only
benchmark-skew: ## Run skew benchmark BENCH_CONFIG=smoke|matrix-100k|matrix-1m (BENCH_ARGS=--resume)
	$(BENCH_RUN) spark-submit $(DRIVER_LOCK) python /app/spark/jobs/benchmark_skew/run.py --config $(BENCH_CONFIG) $(BENCH_ARGS)
verify-benchmark: ## Fail unless every trial of BENCH_CONFIG is ok, correct and has metrics
	$(BENCH_RUN) --entrypoint python spark-submit /app/spark/jobs/benchmark_skew/run.py --config $(BENCH_CONFIG) --verify
report-benchmark: ## Export redacted summary CSV/JSON/Markdown of BENCH_CONFIG to docs/benchmarks
	$(BENCH_RUN) -v "$(CURDIR)/docs/benchmarks:/out" --entrypoint python spark-submit /app/spark/jobs/benchmark_skew/report.py --experiment $$(python3 -c "import json;print(json.load(open('spark/jobs/benchmark_skew/configs/$(BENCH_CONFIG).json'))['experiment_id'])") --out /out
test-benchmark: ## Real-Spark correctness tests for salting/broadcast/AQE variants (no tables)
	$(BENCH_RUN) spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/benchmark_skew/salting_test.py

.PHONY: env-orch config-orch build-orch up-orch smoke-orch restart-orch test-dags airflow-cli e2e
# Run ID derived deterministically from generators/fixtures/orchestration.yaml.
E2E_RUN_ID ?= 5f552019ee41c24af95f
env-orch: env-silver ## Add Airflow secrets/settings to .env without rotating existing values
	$(PYTHON) docker/orch/env.py
config-orch: ## Validate merged core+batch+orch configuration silently
	$(ORCH) config --quiet
build-orch: build-batch ## Build the Airflow image (Spark client jars copied from the Spark image)
	$(ORCH) build airflow
up-orch: env-orch ## Start core+batch, migrate Airflow metadata, then start Airflow on :8081
	$(MAKE) up-batch
	$(ORCH) run --rm --no-deps airflow-init
	$(ORCH) up -d --wait airflow
smoke-orch: ## Check Airflow health, DAG imports, pool and a Spark driver run from Airflow
	$(AIRFLOW_EXEC) curl -fsS http://localhost:8080/api/v2/monitor/health
	$(AIRFLOW_EXEC) airflow dags list-import-errors
	$(AIRFLOW_EXEC) airflow pools get spark_driver
	$(AIRFLOW_EXEC) $(DRIVER_LOCK) spark-submit /app/spark/jobs/smoke.py --verify
restart-orch: ## Restart Airflow; metadata in PostgreSQL and logs volume are preserved
	$(ORCH) restart airflow
	$(ORCH) up -d --wait airflow
test-dags: ## Run DagBag and DAG contract tests inside the Airflow image
	$(ORCH) run --rm --no-deps -v "$(CURDIR)/airflow:/opt/omnichannel/airflow:ro" -v "$(CURDIR)/datahub:/app/datahub:ro" -w /opt/omnichannel --entrypoint python airflow -m pytest -q -p no:cacheprovider airflow/tests
airflow-cli: ## Run an Airflow CLI command in the running container, e.g. ARGS='dags list'
	$(AIRFLOW_EXEC) airflow $(ARGS)
e2e: ## Backfill batch_daily via Airflow: ingest, converging replay (only DP3 may change), replay that changes nothing (needs up-orch)
	$(MAKE) gen-sources GEN_ARGS='--config generators/fixtures/orchestration.yaml'
	$(ORCH) exec -T airflow python - --run-id $(E2E_RUN_ID) < docker/orch/e2e.py
	$(ORCH) exec -T airflow python - --run-id $(E2E_RUN_ID) --reprocess completed --expect-unchanged --allow-changed dp3/publication/ledger.json < docker/orch/e2e.py
	$(ORCH) exec -T airflow python - --run-id $(E2E_RUN_ID) --reprocess completed --expect-unchanged < docker/orch/e2e.py

.PHONY: resume-e2e
resume-e2e: ## Follow a timed-out initial ingest (BACKFILL_ID), then replay twice
	@test -n "$(BACKFILL_ID)" || { echo "Set BACKFILL_ID to the initial ingest ID"; exit 2; }
	$(ORCH) exec -T airflow python - --timeout 18000 --follow-ingest $(BACKFILL_ID) --run-id $(E2E_RUN_ID) < docker/orch/e2e.py
	$(ORCH) exec -T airflow python - --timeout 18000 --run-id $(E2E_RUN_ID) --reprocess completed --expect-unchanged --allow-changed dp3/publication/ledger.json < docker/orch/e2e.py
	$(ORCH) exec -T airflow python - --timeout 18000 --run-id $(E2E_RUN_ID) --reprocess completed --expect-unchanged < docker/orch/e2e.py

.PHONY: iceberg-report
ICEBERG_AS_OF ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
iceberg-report: ## Dry-run Iceberg retention report (ADR-0014); never expires or deletes anything
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/maintenance/iceberg_report.py --as-of $(ICEBERG_AS_OF)

.PHONY: env-query config-query up-query smoke-query restart-query trino-cli query-sql query-samples
TRINO_URL ?= http://127.0.0.1:8083
env-query: env-batch ## Add Phase 6 settings (TRINO_IMAGE) to .env without rotating credentials
	@grep -q '^TRINO_IMAGE=' .env || echo 'TRINO_IMAGE=trinodb/trino:484' >> .env
config-query: ## Validate merged core+batch+query configuration silently
	$(QUERY) config --quiet
up-query: env-query ## Start PostgreSQL, MinIO, Lakekeeper and read-only Trino on :8083 (no Spark/Airflow)
	$(MAKE) up-core
	$(QUERY) up -d --wait lakekeeper
	$(MAKE) init-lakehouse
	$(QUERY) up -d --wait trino
# Local keeps three coexisting datasets (CLAUDE.md); the CI fixture has one.
QUERY_SMOKE_MIN_DATASETS ?= 3
smoke-query: ## Catalogs, schemas, counts, PII masking and denied writes against Trino
	$(PYTHON) docker/query/smoke.py --url $(TRINO_URL) --min-datasets $(QUERY_SMOKE_MIN_DATASETS)
restart-query: ## Restart Trino; configuration is mounted read-only
	$(QUERY) restart trino
	$(QUERY) up -d --wait trino
trino-cli: ## Run the Trino CLI in the container, e.g. ARGS='--execute "SHOW CATALOGS"'
	$(QUERY) exec trino trino $(ARGS)
query-sql: ## Run one sql/trino file, e.g. SQL=sql/trino/01_revenue_by_channel_day.sql PARAMS='dataset_run_id=…'
	$(PYTHON) docker/query/run_sql.py $(SQL) $(foreach p,$(PARAMS),--param $(p)) --url $(TRINO_URL)
query-samples: ## Run all sql/trino samples for every dataset and check invariants (read-only)
	$(PYTHON) docker/query/samples.py --url $(TRINO_URL)
.PHONY: query-jdbc-check
TRINO_JDBC_JAR := .local-data/query/trino-jdbc-484.jar
# Maven Central rate-limits shared IPs (HTTP 429); retry with backoff/Retry-After.
MAVEN_CURL := curl -fsSL --retry 8 --retry-max-time 300 --retry-connrefused
TRINO_JDBC_JAR_URL := https://repo.maven.apache.org/maven2/io/trino/trino-jdbc/484/trino-jdbc-484.jar
query-jdbc-check: ## Connect like DBeaver with Trino JDBC 484 (needs Java 17+ on the host)
	mkdir -p .local-data/query
	test -f $(TRINO_JDBC_JAR) || $(MAVEN_CURL) -o $(TRINO_JDBC_JAR) $(TRINO_JDBC_JAR_URL)
	$(MAVEN_CURL) $(TRINO_JDBC_JAR_URL).sha1 | sed 's|$$|  $(TRINO_JDBC_JAR)|' | sha1sum -c -
	java -cp $(TRINO_JDBC_JAR) docker/query/JdbcCheck.java

.PHONY: verify-query
verify-query: ## Reconcile Trino with Spark (same SQL at ledger snapshots), ledgers and warehouse (needs up-batch + up-query)
	$(BATCH) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/query_parity/main.py
	mkdir -p .local-data/query
	$(BATCH) run --rm --no-deps -T --entrypoint cat spark-submit /runtime/query/parity.json > .local-data/query/parity.json
	$(PYTHON) docker/query/verify.py --expected .local-data/query/parity.json --url $(TRINO_URL)

# Phase 7 streaming (ADR-0016): Kafka KRaft, kafka-ui and a Flink session cluster.
.PHONY: env-stream config-stream build-stream test-flink up-stream init-stream smoke-stream restart-stream status-stream stream-start stream-stop stream-jobs stream-resume
env-stream: env ## Add Phase 7 settings (images, KRaft id, MinIO user flink) without rotating credentials
	$(PYTHON) docker/stream/env.py
config-stream: ## Validate merged core+stream configuration silently
	$(STREAM) config --quiet
build-stream: ## Build the Flink image with the stream jobs jar (runs the JUnit tests)
	$(STREAM) build flink-jobmanager flink-taskmanager
test-flink: ## Compile and run the Flink jobs' JUnit tests in Docker (no cluster needed)
	docker build -q --target build -f docker/images/Dockerfile.flink . >/dev/null
up-stream: env-stream ## Start core + Kafka (topics), kafka-ui and Flink JM/TM; no Spark/Airflow/Trino
	$(MAKE) up-core
	$(STREAM) up -d --wait kafka
	$(MAKE) init-stream
	$(STREAM) up -d --wait kafka-ui flink-jobmanager flink-taskmanager
init-stream: ## Idempotent: Kafka topics + DLQs and the MinIO user flink (services must be healthy)
	$(STREAM) run --rm --no-deps kafka-init
	$(STREAM) run --rm --no-deps stream-minio-init
smoke-stream: ## Kafka produce/consume, Flink cluster + S3 write, MinIO flink limits, no secret in logs
	STREAM_COMPOSE="$(STREAM)" bash docker/stream/smoke.sh
restart-stream: ## Restart Kafka, kafka-ui and Flink; data and topics are kept
	$(STREAM) restart kafka kafka-ui flink-jobmanager flink-taskmanager
	$(STREAM) up -d --wait kafka kafka-ui flink-jobmanager flink-taskmanager
status-stream: ## Show stream service state
	$(STREAM) ps kafka kafka-ui flink-jobmanager flink-taskmanager

.PHONY: gen-stream check-stream-source verify-stream stream-close bronze-stream stream-acceptance
GEN_STREAM_CONFIG ?= generators/stream.yaml
GEN_STREAM_ARGS ?=
# Live runs: lag in simulated time ~ rate per topic x (watermark interval + fetch) / density;
# 50 records/s keeps it in seconds for 60 events/min (ADR-0016 §6).
STREAM_RATE ?= 50
STREAM_GEN = $(STREAM) --profile batch run --rm --no-deps -e KAFKA_BOOTSTRAP=kafka:29092 generator
gen-stream: ## Publish a deterministic order-event stream once (ground truth to S3, records to Kafka; needs up-stream)
	$(STREAM_GEN) stream --config $(GEN_STREAM_CONFIG) --output /data --publish --rate $(STREAM_RATE) $(GEN_STREAM_ARGS)
check-stream-source: ## Read the stream run back from Kafka and compare with its ground truth (read-only)
	$(STREAM_GEN) stream-check --config $(GEN_STREAM_CONFIG) $(GEN_STREAM_ARGS)

STREAM_START ?= latest
STREAM_JOBS_SH = STREAM_COMPOSE="$(STREAM)" bash docker/stream/jobs.sh
stream-start: ## Submit amazon_late and tiktok_dedup (STREAM_START=latest|earliest|<epoch ms>)
	$(STREAM_JOBS_SH) start $(STREAM_START)
stream-resume: ## Resubmit jobs that are not running from their newest retained checkpoint
	$(STREAM_JOBS_SH) resume
stream-stop: ## Stop both jobs with --drain (fires all windows, final savepoint commits the files)
	$(STREAM_JOBS_SH) stop
stream-jobs: ## List Flink jobs
	$(STREAM_JOBS_SH) list
verify-stream: ## Reconcile committed Flink output + DLQs with the ground truth (read-only; after stream-stop)
	$(STREAM_GEN) stream-verify --config $(GEN_STREAM_CONFIG) $(GEN_STREAM_ARGS)
stream-close: ## After stream-stop: write the immutable output manifest that Bronze ingests
	$(STREAM_GEN) stream-close --config $(GEN_STREAM_CONFIG) --output /data $(GEN_STREAM_ARGS)
STREAM_RUN_ID ?=
STREAM_RUN_DATE ?=
bronze-stream: ## Ingest one closed stream run/date into Bronze for amazon and tiktok_shop (needs up-batch)
	@test -n "$(STREAM_RUN_ID)" -a -n "$(STREAM_RUN_DATE)" || { echo "set STREAM_RUN_ID and STREAM_RUN_DATE"; exit 2; }
	for channel in amazon tiktok_shop; do $(MAKE) spark-submit JOB=dp1_bronze BRONZE_ARGS="--run-id $(STREAM_RUN_ID) --run-date $(STREAM_RUN_DATE) --channel $$channel --source stream --mode incremental $(BRONZE_STREAM_ARGS)" || exit 1; done
stream-acceptance: ## Live acceptance: start jobs, paced publish, drain, strict verify, close (needs up-stream)
	STREAM_COMPOSE="$(STREAM)" GEN_STREAM_CONFIG="$(GEN_STREAM_CONFIG_ACCEPT)" GEN_STREAM_ARGS="$(GEN_STREAM_ARGS)" bash docker/stream/acceptance.sh
GEN_STREAM_CONFIG_ACCEPT ?= generators/fixtures/stream-small.yaml

# Phase 8 CDC (ADR-0017 planned): batch datasets must never change while CDC scenarios run.
.PHONY: bronze-cdc verify-bronze-cdc silver-cdc verify-silver-cdc verify-cdc cdc-slot-lag cdc-pause cdc-resume cdc-resnapshot gen-cdc check-cdc-source cdc-batch-guard cdc-batch-guard-record env-cdc config-cdc up-cdc init-cdc register-cdc status-cdc smoke-cdc restart-cdc
CDC_GUARD_BASELINE ?= docker/cdc/batch_guard.baseline
CDC_GUARD_QUERY = docker compose --env-file .env -f docker/compose.core.yml --profile core exec -T postgres sh -c 'psql -X -U "$$POSTGRES_USER" -d sources -At -F " " -f -' < docker/cdc/batch_guard.sql
cdc-batch-guard: ## Fail unless the Walmart rows of the 3 batch datasets equal $(CDC_GUARD_BASELINE)
	@mkdir -p .local-data && $(CDC_GUARD_QUERY) > .local-data/cdc-batch-guard.txt
	@diff -q $(CDC_GUARD_BASELINE) .local-data/cdc-batch-guard.txt >/dev/null && echo '{"event": "cdc_batch_guard", "ok": true}' || { echo '{"event": "cdc_batch_guard", "ok": false}'; exit 1; }
cdc-batch-guard-record: ## Record the guard baseline now (CI: a fresh environment has its own batch rows)
	@mkdir -p $(dir $(CDC_GUARD_BASELINE)) && $(CDC_GUARD_QUERY) > $(CDC_GUARD_BASELINE)
	@echo '{"event": "cdc_batch_guard_recorded"}'
env-cdc: env-stream ## Add Phase 8 settings (Debezium Connect image) without rotating credentials
	$(PYTHON) docker/cdc/env.py
config-cdc: ## Validate merged core+stream+cdc configuration silently
	$(CDC) config --quiet
up-cdc: env-cdc ## Start core + Kafka + Kafka Connect (Debezium), create CDC topics, register the connector
	$(MAKE) up-core
	$(CDC) up -d --wait kafka
	$(MAKE) init-cdc
	$(CDC) up -d --wait kafka-connect
	$(MAKE) register-cdc
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh wait
init-cdc: ## Idempotent CDC topics (data + heartbeat)
	$(CDC) run --rm --no-deps cdc-kafka-init
register-cdc: ## Create or update the walmart-orders connector from docker/cdc/connectors (idempotent)
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh register
status-cdc: ## Connector and task state (exit 1 unless RUNNING)
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh status
smoke-cdc: ## Connector, slot, snapshot, ordered DML probe, heartbeat, no secret leak, batch guard
	CDC_COMPOSE="$(CDC)" bash docker/cdc/smoke.sh
	$(MAKE) --no-print-directory cdc-batch-guard
restart-cdc: ## Restart Kafka Connect; offsets and connector config live in Kafka
	$(CDC) restart kafka-connect
	$(CDC) up -d --wait kafka-connect
GEN_CDC_ARGS ?=
gen-cdc: ## Apply the deterministic CDC scenario once on PostgreSQL (own id prefix; ground truth to S3)
	$(GEN) cdc --config generators/cdc.yaml --output /data --apply $(GEN_CDC_ARGS)
	$(MAKE) --no-print-directory cdc-batch-guard
check-cdc-source: ## Compare the scenario rows in PostgreSQL with the ground truth (read-only)
	$(GEN) cdc-check --config generators/cdc.yaml $(GEN_CDC_ARGS)
CDC_RUN_DATE ?= $(shell date -u +%Y-%m-%d)
bronze-cdc: ## dp1_cdc: new CDC records from Kafka into lh.bronze.walmart_orders_cdc (needs up-cdc + up-batch)
	$(MAKE) spark-submit JOB=dp1_cdc CDC_ARGS="--run-date $(CDC_RUN_DATE) --mode incremental"
verify-bronze-cdc: ## Bronze CDC: unique Kafka coordinates, gap-free offsets, no invalid record (read-only)
	$(MAKE) spark-submit JOB=dp1_cdc CDC_ARGS="--run-date $(CDC_RUN_DATE) --mode verify"
silver-cdc: ## dp1_cdc Silver stage: current state with soft deletes from Bronze CDC (needs up-batch)
	$(MAKE) spark-submit JOB=dp1_cdc_silver CDC_ARGS="--run-date $(CDC_RUN_DATE) --mode incremental"
verify-silver-cdc: ## Silver CDC: one row per order, equal to the latest Bronze event per key (read-only)
	$(MAKE) spark-submit JOB=dp1_cdc_silver CDC_ARGS="--run-date $(CDC_RUN_DATE) --mode verify"
CDC_SCENARIO_ID ?= $(shell $(BIN)/python -c "import yaml; from generators.cdc.scenario import CdcConfig; print(CdcConfig.model_validate(yaml.safe_load(open('generators/cdc.yaml'))).cdc_run_id)" 2>/dev/null)
verify-cdc: ## PostgreSQL walmart.orders = Silver current state; scenario = ground truth (read-only)
	$(MAKE) spark-submit JOB=verify_cdc CDC_ARGS="--run-date $(CDC_RUN_DATE) --scenario $(CDC_SCENARIO_ID)"
CDC_LAG_MAX_BYTES ?= 1073741824
cdc-slot-lag: ## Replication slot health: active, wal_status, retained WAL and flush lag (fails above CDC_LAG_MAX_BYTES)
	@docker compose --env-file .env -f docker/compose.core.yml --profile core exec -T postgres sh -c 'psql -X -U "$$POSTGRES_USER" -d sources -At -F " " -c "SELECT slot_name, active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint FROM pg_replication_slots WHERE slot_name = '"'"'dbz_walmart'"'"'"' \
	  | awk -v max=$(CDC_LAG_MAX_BYTES) '{ok = ($$2 == "t" && $$3 != "lost" && $$4 < max) ? "true" : "false"; printf "{\"event\": \"cdc_slot_lag\", \"slot\": \"%s\", \"active\": %s, \"wal_status\": \"%s\", \"retained_bytes\": %s, \"flush_lag_bytes\": %s, \"ok\": %s}\n", $$1, ($$2 == "t" ? "true" : "false"), $$3, $$4, $$5, ok; found = 1; if (ok == "false") exit 1} END {if (!found) {print "{\"event\": \"cdc_slot_lag\", \"ok\": false, \"reason\": \"slot missing\"}"; exit 1}}'
cdc-pause: ## Pause the connector (slot retains WAL until resumed)
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh pause
cdc-resume: ## Resume the connector; it continues from its offsets
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh resume
cdc-resnapshot: ## Blocking re-snapshot of walmart.orders through the Kafka signal channel (no slot drop)
	CDC_COMPOSE="$(CDC)" bash docker/cdc/connect.sh resnapshot

# Phase 9 governance (ADR-0018): minimal DataHub on the platform's PostgreSQL and Kafka.
.PHONY: env-gov config-gov up-gov init-gov smoke-gov restart-gov
env-gov: env-batch env-stream ## Add Phase 9 settings (DataHub version, generated secrets) and the UI login file
	$(PYTHON) docker/governance/env.py
config-gov: ## Validate merged core+stream+governance configuration silently
	$(GOV) config --quiet
up-gov: env-gov ## Start core + Lakekeeper + Kafka + DataHub (OpenSearch, GMS, frontend on 127.0.0.1:9002); no Spark
	$(MAKE) up-core
	$(GOV) up -d --wait lakekeeper kafka
	$(MAKE) init-lakehouse
	$(MAKE) init-gov
	$(GOV) up -d --wait datahub-opensearch
	@echo "datahub-system-update running; log in .local-data/governance/system-update.log"
	$(GOV) up --no-log-prefix --exit-code-from datahub-system-update datahub-system-update > .local-data/governance/system-update.log 2>&1
	$(GOV) up -d --wait datahub-gms datahub-frontend
init-gov: ## Idempotent: PostgreSQL database/role datahub and ingestion role datahub_ro
	$(GOV) run --rm --no-deps gov-postgres-init
smoke-gov: ## GMS/frontend health, login, GraphQL write/read/delete, no default login, no secret in logs
	GOV_COMPOSE="$(GOV)" bash docker/governance/smoke.sh
restart-gov: ## Restart DataHub services; metadata lives in PostgreSQL, OpenSearch and Kafka
	$(GOV) restart datahub-opensearch datahub-gms datahub-frontend
	$(GOV) up -d --wait datahub-opensearch datahub-gms datahub-frontend
.PHONY: gov-lock build-gov
GOV_LOCK_CMD = pip install -q --user uv==0.9.5 && /tmp/.local/bin/uv pip compile -q --python-version 3.11 --python-platform x86_64-manylinux_2_28 --generate-hashes --no-header requirements.in -o requirements.lock
gov-lock: ## Recompile datahub/requirements.lock (exact versions + hashes) from requirements.in with uv
	docker run --rm --user $(shell id -u):$(shell id -g) -e HOME=/tmp -v "$(CURDIR)/datahub:/w" -w /w python:3.11.11-slim-bookworm sh -c '$(GOV_LOCK_CMD)'
build-gov: ## Build the datahub-ingest image (pinned DataHub CLI from the lock, recipes, lineage tooling)
	$(GOV) build datahub-ingest
.PHONY: gov-ingest
# Warnings fail a run, except for Kafka: its JSON topics have no registry subject, which DataHub reports
# as one warning per topic (ADR-0018 §3).
gov-ingest: ## Run one read-only recipe: make gov-ingest SOURCE=postgres|kafka|iceberg
	@test -f datahub/recipes/$(SOURCE).yml || { echo "SOURCE must name a file in datahub/recipes (postgres, kafka, iceberg)"; exit 2; }
	$(GOV) run --rm --no-deps datahub-ingest ingest $(if $(filter kafka,$(SOURCE)),,--strict-warnings) -c datahub/recipes/$(SOURCE).yml
.PHONY: gov-lineage
gov-lineage: ## Emit dataset lineage from the ledgers (read-only /runtime); DRY_RUN=1 prints the edges
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m lineage.emit_lineage $(if $(DRY_RUN),--dry-run)
.PHONY: up-gov-orch gov-jobs
up-gov-orch: env-orch up-gov ## DataHub + Airflow (no Spark) for the datahub_ingest DAG
	$(ORCH_GOV) run --rm --no-deps airflow-init
	$(ORCH_GOV) up -d --no-deps --wait airflow
gov-jobs: ## Emit Airflow DataFlow/DataJob lineage: DagBag JSON from the Airflow image, emitted by datahub-ingest
	$(ORCH_GOV) run --rm --no-deps -T -e PYTHONPATH=/opt/airflow/plugins:/app -v "$(CURDIR)/.local-data/governance:/out" --entrypoint python airflow -m omnichannel.datahub_export /opt/airflow/dags --out /out/dags.json
	$(GOV) run --rm --no-deps -v "$(CURDIR)/.local-data/governance/dags.json:/tmp/dags.json:ro" -w /app/datahub --entrypoint python datahub-ingest -m lineage.emit_jobs --dags /tmp/dags.json $(if $(DRY_RUN),--dry-run)
.PHONY: gov-metadata
gov-metadata: ## Apply datahub/metadata/metadata.yml (tags, domains, glossary, owners, descriptions); DRY_RUN=1 plans, VERIFY=1 checks drift
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m metadata.apply $(if $(DRY_RUN),--dry-run) $(if $(VERIFY),--verify)
.PHONY: gov-assert gov-assert-negative
gov-assert: ## G1 lineage coverage (sources -> Bronze -> Silver -> Gold -> warehouse, stream, CDC, ledger edges) + metadata drift
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m assertions.lineage_g1 $(G1_ARGS)
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m metadata.apply --verify
gov-assert-negative: ## G1 must fail when a probe entity loses its lineage edge, pass when restored (probe deleted after)
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m assertions.negative_g1 $(G1_ARGS)
.PHONY: gov-refresh gov-idempotency
gov-refresh: ## Full refresh: three recipes, dataset lineage, Airflow job lineage, metadata as code
	$(MAKE) gov-ingest SOURCE=postgres
	$(MAKE) gov-ingest SOURCE=kafka
	$(MAKE) gov-ingest SOURCE=iceberg
	$(MAKE) gov-lineage
	$(MAKE) gov-jobs
	$(MAKE) gov-metadata
gov-idempotency: ## Rerun gov-refresh and require an identical inventory (URN hash and counts)
	bash docker/governance/idempotency.sh
.PHONY: gov-inventory
gov-inventory: ## Dataset counts per platform + URN-set hash from DataHub (LIST=1 prints the URNs)
	$(GOV) run --rm --no-deps -w /app/datahub --entrypoint python datahub-ingest -m tools.inventory $(if $(LIST),--list)

ML_STACK = $(BATCH) -f docker/compose.ml.yml --profile ml
ML_TRAINER = $(ML_STACK) run --rm --no-deps -e GIT_PYTHON_REFRESH=quiet -e RISK_GIT_COMMIT=$(shell git rev-parse HEAD) trainer python -m
.PHONY: env-ml build-ml up-ml export-ml-inputs smoke-ml train-ml ablation-ml verify-ml-model test-ml down-ml
env-ml: env
	$(PYTHON) docker/ml/env.py
build-ml: env-ml
	$(ML_STACK) build trainer
up-ml: build-ml
	$(ML_STACK) up -d --wait mlflow
down-ml:
	$(ML_STACK) stop mlflow
export-ml-inputs: env-ml build-batch
	$(ML_STACK) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/risk_inputs.py --run-date 2026-04-30 --mode incremental
smoke-ml:
	$(ML_STACK) run --rm --no-deps -e GIT_PYTHON_REFRESH=quiet mlflow python -m ml.smoke
.PHONY: dataset-ml
dataset-ml: export-ml-inputs
	$(ML_TRAINER) ml.dataset
train-ml: export-ml-inputs
	$(ML_TRAINER) ml.train
ablation-ml:
	$(ML_TRAINER) ml.ablation
verify-ml-model:
	$(ML_TRAINER) ml.registry
test-ml:
	$(ML_TRAINER) unittest discover -s ml/tests

.PHONY: report-ml
report-ml: ## Read the versioned report offline via the trainer volume
	@$(ML_TRAINER) ml.report $(if $(MODEL_VERSION),--version $(MODEL_VERSION))

.PHONY: test-ml-rollback
test-ml-rollback: ## Inject a registry readback failure on a disposable probe alias
	$(ML_TRAINER) ml.rollback_probe

DP5_STACK = $(BATCH) -f docker/compose.dp5.yml
RISK_RUN_ID ?= a357ac39beb97a574d58
RISK_DATE ?= 2026-04-30
RISK_VERSION ?= 1
RISK_MODE ?= incremental
DP5_DRIVER = $(DP5_STACK) run --rm --no-deps --name omnichannel-spark-driver spark-submit $(DRIVER_LOCK) /opt/spark/bin/spark-submit /app/spark/jobs/dp5_return_risk/main.py
DP5_ARGS = --run-id $(RISK_RUN_ID) --run-date $(RISK_DATE) --mode $(RISK_MODE) --model-version $(RISK_VERSION)
.PHONY: build-dp5 score-return-risk verify-return-risk test-risk-recovery check-risk-trino
build-dp5: env-ml
	@docker image inspect omnichannel/spark:3.5.5-iceberg1.9.2 >/dev/null 2>&1 || $(MAKE) build-batch
	@docker image inspect omnichannel/return-risk:ml-v1 >/dev/null 2>&1 || $(MAKE) build-ml
	$(DP5_STACK) build spark-submit
score-return-risk: build-dp5
	$(DP5_DRIVER) $(DP5_ARGS) $(RISK_ARGS)
verify-return-risk:
	$(DP5_DRIVER) $(DP5_ARGS) --verify
test-risk-recovery: build-dp5
	$(DP5_DRIVER) $(DP5_ARGS) --test-recovery
check-risk-trino:
	$(PYTHON) docker/query/risk_parity.py --url $(TRINO_URL) --run-id $(RISK_RUN_ID) --day $(RISK_DATE) --version $(RISK_VERSION)

APP = $(COMPOSE) -f docker/compose.app.yml --profile app
APP_TOOLS = $(APP) -f docker/compose.app-tools.yml run --rm --no-deps risk-app python -m
.PHONY: env-app build-app app-role prepare-app up-app up-candidate smoke-app parity-app
env-app: env
	$(PYTHON) docker/ml/env.py --app
build-app: env-app
	@docker image inspect omnichannel/return-risk:ml-v1 >/dev/null 2>&1 || $(MAKE) build-ml
	$(APP) build risk-app
app-role: env-app
	$(PYTHON) docker/app/role.py $(COMPOSE) exec -T postgres sh -c 'psql -Xq -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d sources'
prepare-app: build-app app-role
	$(APP_TOOLS) app.prepare $(RISK_RUN_ID)
up-app: build-app app-role
	$(APP) up -d --no-deps --wait risk-app
up-candidate: prepare-app
	RISK_SCOPE=candidate $(APP) up -d --no-deps --wait risk-app
smoke-app:
	$(APP_TOOLS) app.check $(RISK_RUN_ID)
parity-app:
	RISK_SCOPE=candidate $(APP_TOOLS) app.check $(RISK_RUN_ID) --parity

.PHONY: release-app verify-active
release-app: build-dp5
	DP5_TARGET=candidate $(DP5_DRIVER) $(DP5_ARGS) --verify
	DP5_TARGET=active $(DP5_DRIVER) $(DP5_ARGS)
	$(MAKE) up-app RISK_SCOPE=active
verify-active:
	DP5_TARGET=active $(DP5_DRIVER) $(DP5_ARGS) --verify

.PHONY: browser-app
browser-app:
	APP_BROWSER_URL=http://127.0.0.1:$(shell sed -n 's/^RISK_APP_HOST_PORT=//p' .env) $(PYTHON) docker/app/browser.py

.PHONY: app-stop-spark app-stop-query app-start-query app-start-ml app-memory
app-stop-spark:
	$(BATCH) stop spark-worker1 spark-worker2 spark-master
app-stop-query:
	$(QUERY) stop trino
app-start-query:
	$(QUERY) up -d --no-deps --wait trino
app-start-ml:
	$(ML_STACK) up -d --no-deps --wait mlflow
app-memory:
	@docker stats --no-stream --format '{{.Name}} {{.MemUsage}}'

.PHONY: test-app-degraded
test-app-degraded: build-app
	$(APP) run --rm --no-deps risk-app python -m app.degraded $(RISK_RUN_ID)

.PHONY: check-active-trino app-start-spark
check-active-trino:
	$(PYTHON) docker/query/risk_parity.py --active --url $(TRINO_URL) --run-id $(RISK_RUN_ID) --day $(RISK_DATE) --version $(RISK_VERSION)
app-start-spark:
	$(BATCH) up -d --no-deps --wait spark-master spark-worker1 spark-worker2

.PHONY: pull-gov m5-pause-demo m5-pause-orch m5-pause-gov
pull-gov: env-gov
	$(GOV) pull kafka datahub-opensearch datahub-gms datahub-frontend datahub-system-update
m5-pause-demo:
	$(APP) stop risk-app
	$(QUERY) stop trino
	$(ML_STACK) stop mlflow
m5-pause-orch:
	$(ORCH) stop airflow spark-master spark-worker1 spark-worker2
m5-pause-gov:
	$(GOV) stop datahub-frontend datahub-gms datahub-opensearch kafka

.PHONY: build-risk-orch up-risk-orch test-risk-dag
build-risk-orch: build-dp5
	@docker image inspect omnichannel/airflow:3.3.2-spark3.5.5 >/dev/null 2>&1 || $(MAKE) build-orch
	docker build -t omnichannel/airflow:risk-v1 -f docker/images/Dockerfile.airflow-risk .
up-risk-orch: build-risk-orch
	AIRFLOW_IMAGE=omnichannel/airflow:risk-v1 $(MAKE) up-orch
test-risk-dag:
	$(AIRFLOW_EXEC) airflow dags test dp5_return_risk $(RISK_DATE)

.PHONY: check-risk-lineage
check-risk-lineage: ## Validate completed DP5 and training pins without starting DataHub
	$(BATCH) run --rm --no-deps -v "$(CURDIR)/datahub:/app/datahub:ro" -w /app/datahub --entrypoint python spark-submit -m lineage.emit_lineage --dry-run

.PHONY: m5-pause-stream m5-pause-cdc
m5-pause-stream: ## Stop the stream cluster after draining both jobs, keep Kafka for CDC
	$(STREAM) stop flink-taskmanager flink-jobmanager kafka-ui
m5-pause-cdc: ## Stop Connect after CDC verification, keep Kafka for governance
	$(CDC) stop kafka-connect
