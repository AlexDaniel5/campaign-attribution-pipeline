"""Integration test: the pipeline survives messy production deliveries.

Runs ``campaign_attribution.scenarios`` (two weeks of DAILY extracts through
the real loader, dbt build, checks and rollback; see its docstring for the
schedule) and asserts what every delivery must have done:

  * duplicate, stale and corrected member rows are classified and resolved
    to the right version in int_campaign_touches;
  * a backfilled file whose business date is outside the 3-day lookback is
    still processed (the watermark is load time);
  * a load-only day is picked up by the next build;
  * every failed attempt (load error, failed dbt tests after the
    incremental model and snapshots ran, a crash) leaves every stateful
    relation identical to its state before the attempt, records itself as
    failed, and never becomes a drift or volume baseline;
  * retries of the corrected files succeed;
  * corrections, silent corrections and a hard delete reach the snapshots;
  * the incrementally maintained warehouse equals a full refresh.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import timedelta

import duckdb
import pytest

from campaign_attribution.generator import simulate_world, simulation_tables
from campaign_attribution.pipeline import (
    CHECKPOINT_SCHEMA,
    REPO_ROOT,
    STATEFUL_RELATIONS,
    baseline_run,
)
from campaign_attribution.profiles import GeneratorConfig
from campaign_attribution.scenarios import LOOKBACK_DAYS, run_scenarios

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def scenario(tmp_path_factory):
    cfg = GeneratorConfig(n_leads=2500, n_campaigns=12, late_arrival_rate=0.2)
    db = tmp_path_factory.mktemp("scenarios") / "warehouse.duckdb"
    result = run_scenarios(db, simulate_world(cfg), summary_dir=db.parent / "runs")
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    yield result, con, cfg, db
    con.close()


def _q(con, sql, params=None):
    return con.execute(sql, params or []).fetchall()


def test_every_delivery_had_the_expected_outcome(scenario):
    result, *_ = scenario
    for step in result.steps:
        if step.expect == "success":
            assert step.summary.status in {"success", "warning"}, step.label
        elif step.expect in {"failed", "loaded"}:
            assert step.summary.status == step.expect, step.label
    assert sum(s.expect == "failed" for s in result.steps) == 3
    assert any(s.expect == "crash" for s in result.steps)


def test_failed_attempts_leave_the_warehouse_exactly_as_before(scenario):
    result, con, *_ = scenario
    attempts = [s for s in result.steps if s.expect in {"failed", "crash"}]
    assert attempts and all(s.state_preserved for s in attempts), [
        s.label for s in attempts if not s.state_preserved
    ]
    failed_ids = [s.summary.run_id for s in result.steps if s.expect == "failed"]
    failed_ids.append(result.facts["crashed_run_id"])
    placeholders = ", ".join("?" * len(failed_ids))
    # No feed rows, no drift-baseline shares from failed runs.
    assert (
        _q(
            con,
            f"select count(*) from raw.raw_campaign_members where _load_id in ({placeholders})",
            failed_ids,
        )[0][0]
        == 0
    )
    assert (
        _q(
            con,
            f"select count(*) "
            f"from monitoring.attribution_share_history "
            f"where run_id in ({placeholders})",
            failed_ids,
        )[0][0]
        == 0
    )
    runs = dict(
        _q(
            con,
            f"select run_id, status || ':' || rolled_back "
            f"from monitoring.pipeline_runs "
            f"where run_id in ({placeholders})",
            failed_ids,
        )
    )
    assert set(runs.values()) == {"failed:true"}
    # No checkpoint or dbt test-audit tables left behind.
    leftovers = _q(
        con,
        "select table_schema from information_schema.tables "
        "where table_schema = ? or table_schema like '%dbt_test__audit'",
        [CHECKPOINT_SCHEMA],
    )
    assert leftovers == []


def test_failed_runs_are_never_a_baseline(scenario):
    result, con, *_ = scenario
    steps = [s for s in result.steps if s.summary is not None]
    for i, step in enumerate(steps):
        if step.expect != "success" or i == 0:
            continue
        expected = next(
            p.summary.run_id
            for p in reversed(steps[:i])
            if p.summary.status in {"success", "warning"}
        )
        assert baseline_run(con, step.summary.run_id) == expected, step.label
    # The retry after each failure compared itself with the last good run.
    retry = result.step("retry after channel fix")
    assert (
        baseline_run(con, retry.summary.run_id)
        == result.step("retry after schema fix").summary.run_id
    )


def test_failures_are_reported_actionably(scenario):
    result, *_ = scenario
    schema = result.step("schema change (renamed column)").summary
    assert "missing required columns ['amount_usd']" in schema.error
    assert "['amount']" in schema.error and "rename" in schema.error
    fk = result.step("unknown campaign id (dbt fails)").summary
    by_name = {f["name"]: f for f in fk.failures}
    rel = next(f for n, f in by_name.items() if n.startswith("relationships_stg_campaign_members"))
    assert "raw_campaigns" in rel["hint"]
    assert {"from_field": 9999} in rel["sample"]
    channel = result.step("unmapped channel (dbt fails)").summary
    assert any(f["name"] == "not_null_stg_campaigns_channel" for f in channel.failures)
    assert channel.rolled_back and fk.rolled_back and schema.rolled_back


def test_feed_rows_are_classified(scenario):
    result, *_ = scenario
    dup = result.step("duplicate re-delivery").summary.metrics
    assert dup["feed_duplicates"] >= result.facts["duplicate_rows"]
    stale = result.step("stale re-delivery").summary.metrics
    assert stale["feed_stale"] >= len(result.facts["stale"]) > 0
    corr = result.step("corrections").summary.metrics
    assert corr["feed_corrections"] == len(result.facts["member_corrections"]) > 0


def test_touches_resolve_to_the_right_version(scenario):
    result, con, *_ = scenario
    for mid, status in result.facts["stale"].items():
        assert _q(
            con,
            "select member_status "
            "from intermediate.int_campaign_touches "
            "where campaign_member_id = ?",
            [mid],
        ) == [(status,)]
    for mid, (column, value) in result.facts["member_corrections"].items():
        got = _q(
            con,
            f"select {column} from intermediate.int_campaign_touches where campaign_member_id = ?",
            [mid],
        )
        assert got == [(value,)], (mid, column)
    total, distinct = _q(
        con,
        "select count(*), count(distinct campaign_member_id) "
        "from intermediate.int_campaign_touches",
    )[0]
    assert total == distinct


def test_backfill_outside_the_lookback_window_is_processed(scenario):
    result, con, *_ = scenario
    backfill = result.step("late backfill of day 5").summary
    assert set(backfill.load.stale_tables_skipped) == {
        "raw_campaigns",
        "raw_leads",
        "raw_contacts",
        "raw_opportunities",
    }
    members = result.facts["backfill_members"]
    assert members, "the day-5 file carried member rows"
    newest_before = _q(
        con,
        "select max(_extract_date) from raw.raw_campaign_members where _loaded_at < ?",
        [backfill.loaded_at],
    )[0][0]
    # Its business date is outside the lookback relative to what was loaded...
    assert (newest_before - backfill.extract_date).days > LOOKBACK_DAYS
    # ...yet every member it carried is in the touch table.
    placeholders = ", ".join("?" * len(members))
    found = _q(
        con,
        f"select count(distinct campaign_member_id) "
        f"from intermediate.int_campaign_touches "
        f"where campaign_member_id in ({placeholders})",
        members,
    )[0][0]
    assert found == len(members)


def test_load_only_day_is_picked_up_by_the_next_build(scenario):
    result, con, *_ = scenario
    load_only = result.step("load only (orchestrator outage)").summary
    rows = _q(
        con,
        "select count(*), count(*) filter (where t.campaign_member_id is null) "
        "from raw.raw_campaign_members r "
        "left join intermediate.int_campaign_touches t using (campaign_member_id) "
        "where r._load_id = ?",
        [load_only.run_id],
    )[0]
    assert rows[0] > 0 and rows[1] == 0


def test_quarantine_and_schema_drift_are_recorded(scenario):
    result, con, *_ = scenario
    day9 = result.step("additive column + malformed rows").summary
    assert day9.status == "warning"
    assert day9.load.ignored_columns == {"raw_campaign_members": ["utm_source"]}
    assert day9.load.rows_rejected["raw_campaign_members"] == 2
    # Only day 9's rows: the failed day-11 delivery's quarantined row was
    # rolled back with it.
    reasons = sorted(r for (r,) in _q(con, "select reason from raw.raw_rejected_rows"))
    assert reasons == [
        "campaign_member_id is NULL",
        "touch_date: 31/12/2026 is not a valid DATE",
    ]
    failed11 = result.step("unknown campaign id (dbt fails)").summary
    assert failed11.load.rows_rejected["raw_campaign_members"] == 1
    stored = json.loads(
        _q(
            con,
            "select ignored_columns from monitoring.pipeline_runs where run_id = ?",
            [day9.run_id],
        )[0][0]
    )
    assert stored == {"raw_campaign_members": ["utm_source"]}


def test_corrections_and_deletes_reach_the_history(scenario):
    result, con, *_ = scenario
    opp = result.facts["silent_opportunity"]
    silent = _q(
        con,
        "select count(*) "
        "from marts.fct_opportunity_history "
        "where opportunity_id = ? and is_silent_correction and amount_changed",
        [opp],
    )[0][0]
    assert silent == 1
    assert result.step("corrections").summary.metrics["opportunities_silent_changes"] == 1
    campaign_id, budget = result.facts["budget_correction"]
    versions = _q(
        con,
        "select budget_usd "
        "from snapshots.snp_campaigns "
        "where campaign_id = ? and dbt_valid_to is null",
        [campaign_id],
    )
    assert versions == [(budget,)]
    deleted = result.facts["deleted_opportunity"]
    assert _q(
        con,
        "select bool_and(is_deleted), bool_or(is_current) "
        "from marts.fct_opportunity_history "
        "where opportunity_id = ?",
        [deleted],
    ) == [(True, False)]
    assert (
        _q(
            con,
            "select count(*) from marts.fct_attribution_credits where opportunity_id = ?",
            [deleted],
        )[0][0]
        == 0
    )


def test_incremental_state_equals_a_full_refresh(scenario):
    result, *_ = scenario
    assert result.reconciliation and not any(result.reconciliation.values()), result.reconciliation


def test_every_stateful_relation_is_checkpointed(scenario):
    """A new snapshot or incremental model must be added to STATEFUL_RELATIONS,
    or a rollback would not restore it."""
    manifest = json.loads((REPO_ROOT / "target" / "manifest.json").read_text())
    stateful = {
        f"{n['schema']}.{n['alias']}"
        for n in manifest["nodes"].values()
        if n["resource_type"] == "snapshot"
        or (n["resource_type"] == "model" and n["config"].get("materialized") == "incremental")
    }
    assert stateful and stateful <= set(STATEFUL_RELATIONS)


def test_run_summaries_were_written(scenario):
    result, _, cfg, db = scenario
    files = list((db.parent / "runs").glob("run_*.md"))
    assert len(files) == sum(s.summary is not None for s in result.steps)
    run_id = result.step("unknown campaign id (dbt fails)").summary.run_id
    day = (cfg.as_of - timedelta(days=1)).isoformat()
    text = (db.parent / "runs" / f"run_{day}_{run_id}.md").read_text()
    assert "Rolled back" in text and "failing row" in text and "what to check" in text


def test_operations_report_summarises_the_history(scenario):
    from campaign_attribution.ops_report import build_report

    _, con, cfg, _ = scenario
    text = build_report(con, today=cfg.as_of)
    failed = _q(con, "select count(*) from monitoring.pipeline_runs where status = 'failed'")[0][0]
    assert failed >= 4 and f"{failed} failed" in text
    assert "rolled back" in text
    assert "## Freshness" in text and "The newest delivery is built." in text
    assert "utm_source" in text  # ignored upstream column surfaced for review
    assert "## Most frequent failures (dbt nodes and loads)" in text
    assert "incremental state equals a full refresh" in text
    assert "## Attribution drift between successful runs" in text


# --- failures outside the drill schedule ----------------------------------


@pytest.fixture(scope="module")
def small_world():
    return simulate_world(GeneratorConfig(n_leads=1500, n_campaigns=10))


def _first_delivery(world):
    from campaign_attribution.extract import render_extract

    data = render_extract(world, world.config.as_of)
    data.update(simulation_tables(world))
    return data


def test_failed_first_delivery_leaves_no_marts_behind(small_world, tmp_path):
    from campaign_attribution.pipeline import Delivery, Pipeline

    db = tmp_path / "warehouse.duckdb"
    data = _first_delivery(small_world)
    orphan = {**data["raw_campaign_members"][0], "campaign_member_id": 9_000_000}
    data["raw_campaign_members"].append({**orphan, "campaign_id": 9999})
    pipeline = Pipeline(db, summary_dir=tmp_path / "runs", sample_failures=False)
    s = pipeline.process(Delivery(small_world.config.as_of, data), raise_on_failure=False)
    assert s.status == "failed" and s.rolled_back
    con = duckdb.connect(str(db))
    try:
        assert _q(con, "select count(*) from raw.raw_opportunities")[0][0] == 0
        # The marts were rebuilt from the (empty) restored raw tables, so the
        # rejected delivery is not what the dashboard or report would show.
        assert _q(con, "select count(*) from marts.fct_attribution_credits")[0][0] == 0
        assert _q(con, "select count(*) from marts.fct_campaign_attribution_roi")[0][0] == 0
    finally:
        con.close()


def test_unexpected_error_is_rolled_back_and_recorded(small_world, tmp_path, monkeypatch):
    import campaign_attribution.pipeline as pl
    from campaign_attribution.scenarios import state_digest

    db = tmp_path / "warehouse.duckdb"
    as_of = small_world.config.as_of
    pipeline = pl.Pipeline(db, summary_dir=tmp_path / "runs", sample_failures=False)
    first = pl.deliveries_for(small_world, [as_of - timedelta(days=1), as_of])
    pipeline.process(first[0])
    before = state_digest(db)

    def broken(con):  # a bug after dbt has updated snapshots and touches
        raise RuntimeError("boom")

    monkeypatch.setattr(pl, "_metrics", broken)
    s = pipeline.process(first[1], raise_on_failure=False)
    assert s.status == "failed" and s.rolled_back and "RuntimeError" in s.error
    assert state_digest(db) == before
    con = duckdb.connect(str(db))
    try:
        assert _q(
            con, "select status from monitoring.pipeline_runs where run_id = ?", [s.run_id]
        ) == [("failed",)]
    finally:
        con.close()
    monkeypatch.undo()
    assert pipeline.process(first[1]).status in ("success", "warning")


def test_failure_after_a_load_only_first_delivery_rolls_back_cleanly(small_world, tmp_path):
    """Nothing was ever built: the rollback must rebuild everything, not fail."""
    import campaign_attribution.pipeline as pl

    as_of = small_world.config.as_of
    first, second = pl.deliveries_for(small_world, [as_of - timedelta(days=1), as_of])
    second.data["raw_campaign_members"].append(
        {**second.data["raw_campaign_members"][0], "campaign_member_id": 9_000_001,
         "campaign_id": 9999}
    )  # fmt: skip
    pipeline = pl.Pipeline(tmp_path / "w.duckdb", summary_dir=tmp_path / "runs",
                           sample_failures=False)  # fmt: skip
    loaded = pipeline.process(dataclasses.replace(first, build=False))
    assert loaded.status == "loaded"
    s = pipeline.process(second, raise_on_failure=False)
    assert s.status == "failed" and s.rolled_back
    assert "Rollback did not complete" not in (s.error or "")
