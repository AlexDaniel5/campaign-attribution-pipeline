# Convenience targets for the campaign attribution pipeline.
# All commands assume the virtualenv is active and run from the repo root.
# Every target that touches dbt depends on its prerequisites, so any target
# works on a fresh checkout (e.g. `make dbt-test` builds the warehouse first).

export DBT_PROFILES_DIR := $(CURDIR)
export DUCKDB_PATH ?= $(CURDIR)/warehouse.duckdb
SEED ?= 42
LEADS ?= 20000
CAMPAIGNS ?= 30
EXTRACTS ?= 4
GEN_ARGS := --seed $(SEED) --leads $(LEADS) --campaigns $(CAMPAIGNS)

DBT_DEPS_STAMP := dbt_packages/.installed

.PHONY: install install-dev deps warehouse build dbt-test unit-test freshness pytest \
        integration-test pipeline bootstrap robustness analysis report \
        lint lint-python lint-sql format docs all clean

install:
	python -m pip install -r requirements.txt

install-dev:
	python -m pip install -r requirements-dev.txt

# Install dbt packages (dbt_utils); re-run only when packages change.
deps: $(DBT_DEPS_STAMP)
$(DBT_DEPS_STAMP): packages.yml package-lock.yml
	dbt deps
	touch $@

# Simulate the CRM and load one full extract (plus ground truth) into DuckDB.
warehouse:
	python -m campaign_attribution.build_warehouse --db "$(DUCKDB_PATH)" $(GEN_ARGS)

# Seeds, snapshots and every model (raw -> staging -> intermediate -> marts), no tests.
build: deps warehouse
	dbt build --exclude-resource-type test unit_test

# Build everything and run every dbt test (data tests + unit tests) in DAG order.
dbt-test: deps warehouse
	dbt build

# dbt unit tests only. Inputs are mocked, but dbt reads the column types of
# upstream models from the warehouse, so the models must be built first.
unit-test: build
	dbt test --select test_type:unit

# Source freshness of the raw extract (_loaded_at).
freshness: warehouse
	dbt source freshness

# Fast Python suite (generator, extracts, loader, Markov, pipeline helpers).
pytest:
	python -m pytest

# Slow: runs the multi-extract pipeline with dbt and checks that incremental
# processing equals a full refresh.
integration-test: deps
	python -m pytest -m integration

# Recurring-job simulation: EXTRACTS monthly extracts, each loaded and built,
# with monitoring tables and a Markdown run summary per run (target/pipeline_runs).
pipeline: deps
	python -m campaign_attribution.pipeline --db "$(DUCKDB_PATH)" --fresh \
		--extracts $(EXTRACTS) $(GEN_ARGS)

# Bootstrap intervals for campaign shares (needs a built warehouse).
bootstrap:
	python -m campaign_attribution.analysis bootstrap --db "$(DUCKDB_PATH)"

# Re-simulate alternative worlds / tracking quality / dropped channels (~1 min).
robustness: deps
	python -m campaign_attribution.analysis robustness --db "$(DUCKDB_PATH)" $(GEN_ARGS)

analysis: dbt-test bootstrap robustness

# Static HTML report at target/report/attribution_report.html.
report: analysis
	python -m campaign_attribution.report --db "$(DUCKDB_PATH)"

lint: lint-python lint-sql

lint-python:
	ruff check .
	ruff format --check .

lint-sql: deps
	sqlfluff lint models tests analyses

format: deps
	ruff format .
	ruff check --fix .
	sqlfluff fix models tests analyses

# Generate the dbt docs site into target/ (open with `dbt docs serve`).
docs: dbt-test
	dbt docs generate

# Everything CI runs: warehouse + dbt build (all tests) + both pytest suites.
all: dbt-test pytest integration-test

clean:
	rm -f "$(DUCKDB_PATH)" "$(DUCKDB_PATH).wal"
	rm -rf target dbt_packages logs .pytest_cache .ruff_cache
