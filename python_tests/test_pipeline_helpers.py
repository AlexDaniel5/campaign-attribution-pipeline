"""Fast tests for the orchestration, monitoring and analysis helpers."""

from __future__ import annotations

from datetime import date

import duckdb
import pytest

from campaign_attribution.analysis import _markov_credits, _percentile, _ranks, _spearman
from campaign_attribution.loader import create_schema
from campaign_attribution.pipeline import (
    _MONITORING_DDL,
    MONITORING_SCHEMA,
    Check,
    RunSummary,
    _checks,
    _resume_point,
    extract_schedule,
    render_summary,
)

BASE_METRICS = {
    "raw_member_rows": 120.0,
    "touches": 100.0,
    "duplicate_touch_ids": 0.0,
    "late_touches": 3.0,
    "leads": 500.0,
    "leads_missing_source": 10.0,
    "opportunities": 40.0,
    "unmapped_channels": 0.0,
    "pipeline_usd": 1_000_000.0,
    "unattributed_pipeline_share": 0.2,
    "snapshot_opportunity_versions": 40.0,
}


def test_extract_schedule_ends_on_as_of_and_is_ascending():
    dates = extract_schedule(date(2026, 10, 24), extracts=3, interval_days=30)
    assert dates == [date(2026, 8, 25), date(2026, 9, 24), date(2026, 10, 24)]
    with pytest.raises(ValueError):
        extract_schedule(date(2026, 10, 24), extracts=0, interval_days=30)


def test_checks_pass_on_healthy_metrics():
    checks = _checks(BASE_METRICS, previous=dict(BASE_METRICS, leads=400.0))
    assert {c.status for c in checks} == {"pass"}


def test_checks_flag_problems_with_actionable_detail():
    bad = dict(BASE_METRICS, unattributed_pipeline_share=0.5, unmapped_channels=2.0, leads=300.0)
    by_name = {c.name: c for c in _checks(bad, previous=BASE_METRICS)}
    assert by_name["unattributed pipeline share"].status == "warn"
    assert by_name["unmapped channel labels"].status == "fail"
    assert "seeds/channel_mapping.csv" in by_name["unmapped channel labels"].detail
    assert by_name["leads did not shrink"].status == "fail"
    assert "500 -> 300" in by_name["leads did not shrink"].detail


def test_duplicate_touches_fail_the_deduplication_check():
    bad = dict(BASE_METRICS, duplicate_touch_ids=2.0)
    by_name = {c.name: c for c in _checks(bad, previous=None)}
    assert by_name["member feed deduplication"].status == "fail"


def _monitored_warehouse():
    con = duckdb.connect(":memory:")
    create_schema(con)
    con.execute(f"create schema {MONITORING_SCHEMA}")
    for table, ddl in _MONITORING_DDL.items():
        con.execute(f"create table {MONITORING_SCHEMA}.{table} ({ddl})")
    for d in ("2026-08-25", "2026-09-24"):
        con.execute(
            "insert into raw.raw_campaign_members (campaign_member_id, _extract_date) "
            "values (?, ?)",
            [len(d), d],
        )
    return con


def _record_run(con, extract_date, status):
    con.execute(
        f"insert into {MONITORING_SCHEMA}.pipeline_runs (run_id, extract_date, status) "
        "values ('r', ?, ?)",
        [extract_date, status],
    )


def test_failed_extract_is_rolled_back_so_it_can_be_retried():
    con = _monitored_warehouse()
    _record_run(con, "2026-08-25", "success")
    _record_run(con, "2026-09-24", "failed")
    assert _resume_point(con) == date(2026, 8, 25)
    dates = con.execute("select distinct _extract_date from raw.raw_campaign_members").fetchall()
    assert dates == [(date(2026, 8, 25),)]


def test_committed_or_unmonitored_extracts_are_kept():
    con = _monitored_warehouse()
    assert _resume_point(con) == date(2026, 9, 24)  # loaded outside the pipeline
    _record_run(con, "2026-09-24", "failed")
    _record_run(con, "2026-09-24", "warning")  # a later retry succeeded
    assert _resume_point(con) == date(2026, 9, 24)
    assert con.execute("select count(*) from raw.raw_campaign_members").fetchall()[0][0] == 2


def test_run_summary_lists_failures_checks_and_drift():
    s = RunSummary(run_id="abc", extract_date=date(2026, 10, 24), status="failed")
    s.timings = {"load": 0.5, "dbt": 10.0}
    s.dbt_counts = {"pass": 10, "error": 1}
    s.failures = [{"node": "model.x", "status": "error", "message": "boom", "file": "m.sql"}]
    s.checks = [Check("unmapped channel labels", "fail", "2 campaigns ...")]
    s.drift = [
        {
            "attribution_model": "linear",
            "campaign_id": 3,
            "previous_share": 0.1,
            "current_share": 0.2,
        }
    ]
    text = render_summary(s)
    assert "FAILED" in text
    assert "**model.x** (error, m.sql): boom" in text
    assert "[FAIL] unmapped channel labels" in text
    assert "linear campaign 3: 10.0% -> 20.0%" in text


def test_percentile_interpolates():
    assert _percentile([0.0, 1.0, 2.0, 3.0, 4.0], 0.5) == 2.0
    assert _percentile([0.0, 10.0], 0.25) == 2.5


def test_ranks_break_ties_by_campaign_id():
    assert _ranks({5: 0.2, 3: 0.2, 9: 0.6}) == {9: 1, 3: 2, 5: 3}


def test_spearman_ignores_campaigns_without_credit():
    a = {1: 0.5, 2: 0.3, 3: 0.2, 4: 0.1}
    b = {1: 0.6, 2: 0.25, 3: 0.15, 4: 0.0}  # campaign 4 dropped from tracking
    assert _spearman(a, b) == pytest.approx(1.0)
    assert _spearman(a, {1: 0.1, 2: 0.2, 3: 0.3, 4: 0.4}) == pytest.approx(-1.0)


def test_markov_credits_mirror_the_dbt_model():
    # Normalised weights; a campaign touched twice gets both touches' credit.
    assert _markov_credits([1, 2, 1], {1: 0.25, 2: 0.5}) == pytest.approx({1: 0.5, 2: 0.5})
    # Every weight zero -> equal split (the SQL model's fallback).
    assert _markov_credits([7, 8], {}) == pytest.approx({7: 0.5, 8: 0.5})
