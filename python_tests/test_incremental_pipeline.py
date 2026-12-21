"""Integration test: incremental processing equals a full refresh.

Runs the real pipeline (simulate -> load -> dbt build) over three monthly
extracts, so int_campaign_touches is built incrementally from a change
feed containing late arrivals, status updates and duplicate deliveries.
It then checks that:

  * re-running dbt with no new data changes nothing (idempotency);
  * a --full-refresh rebuild from the same raw data produces identical
    touches and identical attribution results;
  * snapshots accumulated history across the extracts.

Slow (several dbt builds), so marked ``integration``; run with
``pytest -m integration``.
"""

from __future__ import annotations

import json
from datetime import timedelta

import duckdb
import pytest

from campaign_attribution.generator import simulate_world
from campaign_attribution.pipeline import extract_schedule, run_dbt, run_pipeline
from campaign_attribution.profiles import GeneratorConfig

pytestmark = pytest.mark.integration

# Row-level outputs must match bit for bit. Aggregate marts are compared
# within a relative tolerance: DuckDB sums floats in parallel, so the last
# bits of an aggregate can vary between any two runs of the same query.
EXACT = {
    "intermediate.int_campaign_touches": "campaign_member_id",
    "intermediate.int_markov_campaign_weights": "campaign_id",
    "marts.fct_attribution_credits": "attribution_model, opportunity_id, campaign_member_id",
}
APPROX = {
    "marts.fct_campaign_attribution_roi": "attribution_model, campaign_id",
    "marts.fct_attribution_model_evaluation": "attribution_model",
}


def _snapshot_tables(db):
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    try:
        return {
            table: con.execute(f"select * from {table} order by {key}").fetchall()
            for table, key in {**EXACT, **APPROX}.items()
        }
    finally:
        con.close()


def _assert_same(actual, expected):
    for table in EXACT:
        assert actual[table] == expected[table], table
    for table in APPROX:
        assert len(actual[table]) == len(expected[table]), table
        for got, want in zip(actual[table], expected[table], strict=True):
            for g, w in zip(got, want, strict=True):
                if isinstance(w, float):
                    assert g == pytest.approx(w, rel=1e-9, nan_ok=True), (table, want)
                else:
                    assert g == w, (table, want)


@pytest.fixture(scope="module")
def pipeline_db(tmp_path_factory):
    cfg = GeneratorConfig(n_leads=2500, n_campaigns=12, late_arrival_rate=0.2)
    world = simulate_world(cfg)
    db = tmp_path_factory.mktemp("pipeline") / "warehouse.duckdb"
    dates = extract_schedule(cfg.as_of, extracts=3, interval_days=30)
    summaries = run_pipeline(db, world, dates, summary_dir=db.parent / "runs")
    return db, cfg, summaries


def test_every_run_succeeded_and_was_monitored(pipeline_db):
    db, _, summaries = pipeline_db
    assert [s.status for s in summaries] != []
    assert all(s.status in {"success", "warning"} for s in summaries)
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    assert con.execute("select count(*) from monitoring.pipeline_runs").fetchall()[0][0] == 3
    con.close()


def test_incremental_run_is_idempotent(pipeline_db):
    db, cfg, _ = pipeline_db
    before = _snapshot_tables(db)
    vars_ = json.dumps({"as_of_date": cfg.as_of.isoformat()})
    res = run_dbt(["run", "--vars", vars_, "--quiet"], db)
    assert res.success
    _assert_same(_snapshot_tables(db), before)


def test_incremental_equals_full_refresh(pipeline_db):
    db, cfg, _ = pipeline_db
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    late = con.execute(
        "select count(*) from intermediate.int_campaign_touches t "
        "where t._extract_date > t.touch_date + interval 30 day"
    ).fetchall()[0][0]
    versions, members = con.execute(
        "select count(*), count(distinct campaign_member_id) from raw.raw_campaign_members"
    ).fetchall()[0]
    con.close()
    # The feed really exercised the incremental logic.
    assert late > 0, "expected touches that arrived in a later extract"
    assert versions > members, "expected updates / duplicate deliveries"

    incremental = _snapshot_tables(db)
    vars_ = json.dumps({"as_of_date": cfg.as_of.isoformat()})
    res = run_dbt(["run", "--full-refresh", "--vars", vars_, "--quiet"], db)
    assert res.success
    _assert_same(_snapshot_tables(db), incremental)


def test_snapshots_accumulated_history(pipeline_db):
    db, cfg, _ = pipeline_db
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    multi_version, stage_changes = con.execute(
        "select count(distinct opportunity_id) filter (where version_number > 1), "
        "count(*) filter (where stage_changed) from marts.fct_opportunity_history"
    ).fetchall()[0]
    first_seen = con.execute(
        "select min(cast(dbt_valid_from as date)) from snapshots.snp_opportunities"
    ).fetchall()[0][0]
    con.close()
    assert multi_version > 0
    assert stage_changes > 0  # deals progressed between extracts
    assert first_seen <= cfg.as_of - timedelta(days=60)


def test_out_of_order_extract_is_rejected(pipeline_db, tmp_path):
    from campaign_attribution.pipeline import PipelineError

    db, cfg, _ = pipeline_db
    world = simulate_world(GeneratorConfig(n_leads=2500, n_campaigns=12, late_arrival_rate=0.2))
    with pytest.raises(PipelineError, match="not after the last loaded extract"):
        run_pipeline(db, world, [cfg.as_of - timedelta(days=45)], summary_dir=tmp_path)


def test_bootstrap_and_report_run_on_the_pipeline_warehouse(pipeline_db, tmp_path):
    """Smoke test: the analysis and report layers work on a real build."""
    from campaign_attribution.analysis import bootstrap
    from campaign_attribution.report import build_report

    db, _, _ = pipeline_db
    con = duckdb.connect(str(db))
    try:
        rows = bootstrap(con, n_boot=20, seed=1)
        point = dict(
            ((m, c), s)
            for m, c, s in con.execute(
                "select attribution_model, campaign_id, coalesce(pipeline_share_of_model, 0) "
                "from marts.fct_campaign_attribution_roi"
            ).fetchall()
        )
    finally:
        con.close()
    assert rows
    for model, campaign, _, share, lo, hi, *_ in rows:
        # The Python re-implementation reproduces the dbt point estimates.
        assert share == pytest.approx(point[(model, campaign)], abs=1e-12)
        assert lo <= hi
    out = build_report(db, tmp_path / "report.html", read_only=False)
    text = out.read_text()
    assert "Which model recovers the true campaign impact?" in text
    assert "<svg" in text
