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
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("streamlit")
pytest.importorskip("plotly")

from streamlit.testing.v1 import AppTest  # noqa: E402

from campaign_attribution.analysis import main as analysis_main  # noqa: E402
from campaign_attribution.dashboard_data import MODEL_LABELS, Warehouse  # noqa: E402
from campaign_attribution.pipeline import REPO_ROOT, run_dbt_subprocess  # noqa: E402
from campaign_attribution.whatif import whatif_warehouse  # noqa: E402

pytestmark = pytest.mark.integration
APP = str(REPO_ROOT / "dashboard" / "app.py")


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
