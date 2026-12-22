"""Dashboard smoke and consistency tests (dashboard/app.py).

Builds a small warehouse with dbt (in a child process), then:

  * checks that the dashboard's queries return what the marts hold;
  * runs the real Streamlit script headlessly (streamlit.testing.AppTest),
    switching models and controls, and fails on any exception;
  * runs one what-if (budget assumptions) end to end through dbt.

Skipped when the optional dashboard dependencies are not installed
(pip install -r requirements-dashboard.txt). Marked ``integration``.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("streamlit")
pytest.importorskip("plotly")

import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from campaign_attribution.analysis import main as analysis_main  # noqa: E402
from campaign_attribution.dashboard_data import MODEL_LABELS, TRUTH_LABELS, Warehouse  # noqa: E402
from campaign_attribution.pipeline import REPO_ROOT, run_dbt_subprocess  # noqa: E402
from campaign_attribution.whatif import whatif_warehouse  # noqa: E402

pytestmark = pytest.mark.integration
APP = str(REPO_ROOT / "dashboard" / "app.py")


@pytest.fixture(autouse=True)
def _restore_main_module():
    """AppTest replaces ``sys.modules["__main__"]`` with the dashboard script
    and leaves it there. Process pools started later in the same pytest
    process (the bootstrap, experiments and calibration) re-run ``__main__``
    in each worker, which would then render the dashboard and crash."""
    main = sys.modules["__main__"]
    yield
    sys.modules["__main__"] = main


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory) -> Path:
    work = tmp_path_factory.mktemp("dashboard")
    db = work / "warehouse.duckdb"
    subprocess.run(
        [sys.executable, "-m", "campaign_attribution.build_warehouse", "--db", str(db),
         "--leads", "3000", "--campaigns", "12"],
        cwd=REPO_ROOT, check=True, capture_output=True,
    )  # fmt: skip
    run_dbt_subprocess(["build", "--exclude-resource-type", "unit_test"], db, work)
    analysis_main(["bootstrap", "--db", str(db), "--replicates", "20"])
    return db


@pytest.fixture
def app_env(warehouse, monkeypatch, tmp_path):
    monkeypatch.setenv("DUCKDB_PATH", str(warehouse))
    monkeypatch.setenv("WHATIF_CACHE_DIR", str(tmp_path / "whatif"))
    return warehouse


def test_queries_reflect_the_marts(warehouse):
    wh = Warehouse(warehouse)
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        n_opps = con.execute("select count(*) from staging.stg_opportunities").fetchall()[0][0]
        n_campaigns = con.execute("select count(*) from staging.stg_campaigns").fetchall()[0][0]
    finally:
        con.close()
    head = wh.headline()
    assert head["opportunities"] == n_opps
    assert 0 <= head["unattributed_share"] <= 1
    roi = wh.roi()
    assert set(roi["attribution_model"]) == set(MODEL_LABELS)
    assert len(roi) == len(MODEL_LABELS) * n_campaigns
    assert not wh.bootstrap_roi().empty
    bias = wh.bias("channel")
    assert set(bias["attribution_model"]) == set(MODEL_LABELS)
    for basis in TRUTH_LABELS:
        campaign = wh.accuracy(basis, "campaign")
        assert set(MODEL_LABELS) <= set(campaign["attribution_model"])
        assert campaign["error"].between(0, 1).all()
        if basis != "leave_one_out":
            journey = wh.accuracy(basis, "journey")
            assert set(journey["attribution_model"]) == set(MODEL_LABELS)
            assert list(journey["accuracy_rank"]) == sorted(journey["accuracy_rank"])
    inc = wh.incrementality()
    assert 0 < inc["shapley_usd"] <= inc["gated_usd"] <= head["pipeline_usd"]
    assert 0 <= inc["credited_not_incremental_share"] < 1


def test_every_tab_renders_for_every_model(app_env):
    at = AppTest.from_file(APP, default_timeout=120)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert not at.error, [e.value for e in at.error]
    assert len(at.tabs) == 10
    for model in MODEL_LABELS:
        at.selectbox(key="model").set_value(model).run()
        assert not at.exception, (model, [e.value for e in at.exception])


def test_controls_rerender_without_errors(app_env):
    at = AppTest.from_file(APP, default_timeout=120)
    at.run()
    half_lives = at.select_slider[0].options
    for hl in (half_lives[0], half_lives[-1]):
        at.select_slider[0].set_value(hl).run()
        assert not at.exception, [e.value for e in at.exception]
    at.segmented_control(key="bias_dim").set_value(
        at.segmented_control(key="bias_dim").options[-1]
    ).run()
    campaigns = at.selectbox(key="campaign").options
    at.selectbox(key="campaign").set_value(campaigns[-1]).run()
    assert not at.exception, [e.value for e in at.exception]
    for basis in TRUTH_LABELS:
        at.segmented_control(key="truth_basis").set_value(basis).run()
        assert not at.exception, (basis, [e.value for e in at.exception])
        # Each deal's split exists for the Shapley truths only.
        metrics = ["campaign"] if basis == "leave_one_out" else ["campaign", "journey"]
        for metric in metrics:
            at.segmented_control(key="accuracy_metric").set_value(metric).run()
            assert not at.exception, (basis, metric, [e.value for e in at.exception])


def test_a_warehouse_being_written_shows_a_busy_message(app_env, tmp_path):
    """DuckDB locks the file per process: while a pipeline run writes it, the
    dashboard must say so, not report a broken warehouse."""
    ready = tmp_path / "writing"
    writer = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time, pathlib, duckdb\n"
            "con = duckdb.connect(sys.argv[1])\n"
            "pathlib.Path(sys.argv[2]).touch()\n"
            "time.sleep(120)\n",
            str(app_env),
            str(ready),
        ]
    )
    try:
        deadline = time.monotonic() + 60
        while not ready.exists():
            assert writer.poll() is None and time.monotonic() < deadline
            time.sleep(0.1)
        st.cache_data.clear()  # cached results would be shown without opening the file
        at = AppTest.from_file(APP, default_timeout=60)
        at.run()
        assert not at.exception, [e.value for e in at.exception]
        assert any("being written by another process" in w.value for w in at.warning)
    finally:
        writer.kill()
        writer.wait()


def test_missing_warehouse_shows_an_actionable_error(monkeypatch, tmp_path):
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "absent.duckdb"))
    at = AppTest.from_file(APP, default_timeout=60)
    at.run()
    assert not at.exception
    assert "make warehouse build" in at.error[0].value


def test_budget_whatif_reruns_the_dbt_model(warehouse, tmp_path):
    base = Warehouse(warehouse).budget_scenarios()
    copy = whatif_warehouse(
        warehouse, {"reallocation_share": 0.4, "budget_response_elasticity": 0.9}, tmp_path
    )
    assert copy != warehouse
    changed = Warehouse(copy).budget_scenarios()
    assert len(changed) == len(base)
    assert not changed["projected_pipeline_change_pct"].equals(
        base["projected_pipeline_change_pct"]
    )
    # Cached: the second request reuses the copy.
    again = whatif_warehouse(
        warehouse, {"reallocation_share": 0.4, "budget_response_elasticity": 0.9}, tmp_path
    )
    assert again == copy
