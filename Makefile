# Convenience targets for the campaign attribution pipeline.
# All commands assume the virtualenv is active and run from the repo root.
# Every target that touches dbt depends on its prerequisites, so any target
# works on a fresh checkout (e.g. `make dbt-test` builds the warehouse first).

export DBT_PROFILES_DIR := $(CURDIR)
export DUCKDB_PATH ?= $(CURDIR)/warehouse.duckdb
SEED ?= 42
LEADS ?= 20000
CAMPAIGNS ?= 30
EXTRACTS ?= 14
INTERVAL ?= 1
SIZES ?= 1000 10000
REPEATS ?= 1
SEEDS ?= 30
JOBS ?= 4
PORT ?= 8501
VENV ?= .venv
GEN_ARGS := --seed $(SEED) --leads $(LEADS) --campaigns $(CAMPAIGNS)

DBT_DEPS_STAMP := dbt_packages/.installed

.PHONY: setup demo install install-dev install-dashboard deps warehouse build dbt-test \
        unit-test freshness pytest integration-test pipeline scenarios ops-report \
        bootstrap robustness stability sensitivity analysis experiments calibration research \
        report dashboard benchmark \
        lint lint-python lint-sql format docs all clean

# One-time setup: a virtualenv with every pinned dependency (incl. the
# dashboard). Then `source .venv/bin/activate`.
setup:
	python3 -m venv $(VENV)
	$(VENV)/bin/python -m pip install -q --upgrade pip
	$(VENV)/bin/python -m pip install -q -r requirements-dev.txt -r requirements-dashboard.txt
	@echo "Done. Activate with: source $(VENV)/bin/activate, then: make demo"

# From nothing to the dashboard: warehouse, dbt build + tests, analyses, report.
demo: analysis report
	@echo "Open the dashboard with: make dashboard"

install:
	python -m pip install -r requirements.txt

install-dev:
	python -m pip install -r requirements-dev.txt

install-dashboard:
	python -m pip install -r requirements-dashboard.txt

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

# Recurring-job simulation: EXTRACTS daily extracts (every INTERVAL days), each
# loaded and built, with monitoring tables and a Markdown run summary per run
# (target/pipeline_runs), then the cross-run operations report.
pipeline: deps
	python -m campaign_attribution.pipeline --db "$(DUCKDB_PATH)" --fresh \
		--extracts $(EXTRACTS) --interval-days $(INTERVAL) $(GEN_ARGS)
	python -m campaign_attribution.ops_report --db "$(DUCKDB_PATH)"

# Production failure drills (~4 min) on their own warehouse: duplicate, stale,
# corrected, late and malformed deliveries, schema drift, failed dbt builds,
# a crash, then incremental vs full-refresh reconciliation.
scenarios: deps
	python -m campaign_attribution.scenarios --db scenarios.duckdb $(GEN_ARGS)
	python -m campaign_attribution.ops_report --db scenarios.duckdb \
		--out target/pipeline_runs/scenarios_ops_report.md

# Operations report over the monitoring history of DUCKDB_PATH.
ops-report:
	python -m campaign_attribution.ops_report --db "$(DUCKDB_PATH)"

# Bootstrap intervals for campaign shares (needs a built warehouse).
bootstrap:
	python -m campaign_attribution.analysis bootstrap --db "$(DUCKDB_PATH)"

# Re-simulate alternative worlds / tracking quality / dropped channels (~1 min).
robustness: deps
	python -m campaign_attribution.analysis robustness --db "$(DUCKDB_PATH)" $(GEN_ARGS)

# Ranking stability and bias consistency across SEEDS simulated worlds (~1 min).
stability: deps
	python -m campaign_attribution.analysis stability --db "$(DUCKDB_PATH)" \
		--seeds $(SEEDS) --jobs $(JOBS) $(GEN_ARGS)

# Accuracy under other conversion, tracking and sales-cycle assumptions (~1-2 min).
sensitivity: deps
	python -m campaign_attribution.analysis sensitivity --db "$(DUCKDB_PATH)" \
		--seeds 3 --jobs $(JOBS) $(GEN_ARGS)

analysis: dbt-test bootstrap robustness stability sensitivity

# Controlled experiments: does the best model move with the simulated
# mechanism? 9 experiments x 10 worlds (~2-4 min; README "Why late-touch
# models win").
experiments: deps
	python -m campaign_attribution.experiments --db "$(DUCKDB_PATH)" --jobs $(JOBS)

# Coverage of the bootstrap intervals: 40 worlds with the same marketing plan
# and re-drawn leads (~2-3 min).
calibration: deps
	python -m campaign_attribution.calibration --db "$(DUCKDB_PATH)" --jobs $(JOBS)

research: experiments calibration

# Static HTML report at target/report/attribution_report.html.
report: analysis
	python -m campaign_attribution.report --db "$(DUCKDB_PATH)"

# Interactive dashboard on DUCKDB_PATH (needs requirements-dashboard.txt and a
# built warehouse: `make demo` first).
dashboard:
	streamlit run dashboard/app.py --server.port $(PORT) -- --db "$(DUCKDB_PATH)"

# Volume benchmarks (results in target/benchmarks; SIZES="1000 10000 100000";
# REPEATS=3 reports median and range, and checks the repeats built identical data).
benchmark: deps
	python -m campaign_attribution.benchmark --sizes $(SIZES) --repeats $(REPEATS)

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
	rm -f "$(DUCKDB_PATH)" "$(DUCKDB_PATH).wal" scenarios.duckdb scenarios.duckdb.wal
	rm -rf target dbt_packages logs .pytest_cache .ruff_cache
