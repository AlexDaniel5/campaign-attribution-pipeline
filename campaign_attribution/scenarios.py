"""Production scenarios: drive the real pipeline through messy deliveries.

    python -m campaign_attribution.scenarios --db scenarios.duckdb --leads 2500 --campaigns 12

simulates a world, then delivers two weeks of DAILY extracts ending on the
simulation's snapshot date, through ``campaign_attribution.pipeline`` (the
same loader, dbt build, checks and rollback that production runs use). The
schedule mixes ordinary days with the failure modes a CRM integration
meets:

  day  0  initial load (full history)
  day  1  ordinary daily delta
  day  2  duplicate re-delivery: yesterday's member file is sent again
  day  3  stale re-delivery: OLDER versions of members that already have
          a newer version (a replayed sync cursor)
  day  4  corrections: members re-delivered with a corrected touch date or
          campaign; a campaign budget fixed (last_modified bumped); a closed
          deal's amount fixed WITHOUT bumping last_modified (silent)
  day  5  missed: the file does not arrive (delivered later as a backfill)
  day  6  ordinary, but the feed now has a hole (day 5): every run warns
          (feed_continuity) until the backfill closes it
  day  7  upstream schema change: raw_opportunities.amount_usd renamed to
          amount -> the load fails, nothing is written; the corrected file
          is re-delivered and succeeds
  day  8  a campaign relabelled to a channel with no mapping -> dbt tests
          fail after the incremental model and snapshots already ran -> the
          run is rolled back; a corrected file succeeds
  day  9  an additive column (utm_source) in the member feed is ignored and
          reported; two malformed member rows are quarantined
  late    the day-5 file arrives after day 9: its full-state tables are
          older than the loaded ones and are skipped; its member rows are
          5 business days old (outside the 3-day lookback) but newly loaded
  day 10  loaded but not built (orchestrator outage)
  day 11  members referencing a campaign that does not exist -> dbt
          relationship test fails -> rollback; corrected retry succeeds.
          From day 11 one opportunity is hard-deleted in the CRM
  day 12  the process dies after loading (crash); the next start restores
          the checkpoint; the file is delivered again and succeeds

Each failed attempt is checked to leave every stateful relation (raw
tables, feed, snapshots, incremental model) byte-identical to its state
before the attempt. At the end the incrementally maintained warehouse is
reconciled against a full refresh. python_tests/test_production_scenarios.py
runs this and asserts the outcome of every step.
"""

from __future__ import annotations

import argparse
import copy
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import duckdb

from campaign_attribution.build_warehouse import (
    add_generator_args,
    config_from_args,
    configure_logging,
)
from campaign_attribution.extract import render_extract
from campaign_attribution.generator import World, simulate_world, simulation_tables
from campaign_attribution.loader import load_extract
from campaign_attribution.pipeline import (
    FEED_TABLE,
    MONITORING_SCHEMA,
    STATEFUL_RELATIONS,
    Delivery,
    Pipeline,
    RunSummary,
    _record,
    checkpoint,
)

log = logging.getLogger("campaign_attribution.scenarios")

Rows = dict[str, list[dict[str, Any]]]
LOOKBACK_DAYS = 3


@dataclass
class Step:
    day: int
    label: str
    expect: str  # success | failed | loaded | crash
    summary: RunSummary | None = None
    state_preserved: bool | None = None  # failed attempts: state identical afterwards


@dataclass
class ScenarioResult:
    steps: list[Step] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)
    reconciliation: dict[str, int] = field(default_factory=dict)

    def step(self, label: str) -> Step:
        return next(s for s in self.steps if s.label == label)


def state_digest(db_path: Path) -> dict[str, tuple[int, str | None]]:
    """Row count and content hash of every relation a rollback must restore."""
    out = {}
    con = duckdb.connect(str(db_path))
    try:
        for rel in (*STATEFUL_RELATIONS, FEED_TABLE, "raw.raw_rejected_rows"):
            schema, table = rel.split(".")
            exists = con.execute(
                "select count(*) from information_schema.tables "
                "where table_schema = ? and table_name = ?",
                [schema, table],
            ).fetchall()[0][0]
            if not exists:
                out[rel] = (-1, None)
                continue
            out[rel] = con.execute(
                f"select count(*), md5(coalesce(string_agg(cast(t as varchar), '|' "
                f"order by cast(t as varchar)), '')) from {rel} as t"
            ).fetchall()[0]
    finally:
        con.close()
    return out


class CrmFeed:
    """What the CRM delivers each day, including persistent corrections.

    Corrections made in the CRM stay made: an override registered on day N
    is applied to every later full-state extract.
    """

    def __init__(self, world: World) -> None:
        self.world = world
        self.overrides: list[tuple[date, str, str, int, dict[str, Any], bool]] = []
        self.deleted: list[tuple[date, str, str, int]] = []

    def correct(
        self, d: date, table: str, key: str, key_value: int, fields: dict[str, Any], bump: bool
    ) -> None:
        self.overrides.append((d, table, key, key_value, fields, bump))

    def delete(self, d: date, table: str, key: str, key_value: int) -> None:
        self.deleted.append((d, table, key, key_value))

    def extract(self, d: date, since: date | None) -> Rows:
        data = render_extract(self.world, d, since=since)
        for start, table, key, value, fields, bump in self.overrides:
            if start > d:
                continue
            for row in data[table]:
                if row[key] == value:
                    row.update(fields)
                    if bump:
                        row["last_modified_date"] = max(row["last_modified_date"], start)
        for start, table, key, value in self.deleted:
            if start <= d:
                data[table] = [r for r in data[table] if r[key] != value]
        if d == self.world.config.as_of:
            data.update(simulation_tables(self.world))
        return data


def run_scenarios(
    db_path: Path, world: World, *, summary_dir: Path | None = None
) -> ScenarioResult:
    """Run the schedule in the module docstring; return every step's outcome."""
    as_of = world.config.as_of
    day = {i: as_of - timedelta(days=12 - i) for i in range(13)}
    feed = CrmFeed(world)
    result = ScenarioResult()
    pipeline = Pipeline(db_path, summary_dir=summary_dir, sample_failures=True)

    def deliver(i: int, label: str, data: Rows, *, expect: str = "success", **kw: Any) -> Step:
        step = Step(i, label, expect)
        before = state_digest(db_path) if expect == "failed" else None
        # Each day's member feed starts after the previous business day.
        kw.setdefault("feed_since", day[i - 1] if i else None)
        delivery = Delivery(day[i], data, label=label, **kw)
        step.summary = pipeline.process(delivery, raise_on_failure=False)
        if before is not None:
            step.state_preserved = state_digest(db_path) == before
        result.steps.append(step)
        log.info("day %d %-28s -> %s", i, label, step.summary.status)
        return step

    def mutate(data: Rows, fn: Callable[[Rows], None]) -> Rows:
        out = copy.deepcopy(data)
        fn(out)
        return out

    # day 0-1: initial load and an ordinary day.
    deliver(0, "initial load", feed.extract(day[0], None))
    d1 = feed.extract(day[1], day[0])
    deliver(1, "daily", d1)

    # day 2: duplicate re-delivery of yesterday's member file.
    d2 = feed.extract(day[2], day[1])
    d2["raw_campaign_members"] = d2["raw_campaign_members"] + copy.deepcopy(
        d1["raw_campaign_members"]
    )
    result.facts["duplicate_rows"] = len(d1["raw_campaign_members"])
    deliver(2, "duplicate re-delivery", d2)

    # day 3: stale re-delivery of superseded versions.
    versions: dict[int, list] = {}
    for v in world.member_versions:
        if v.available_date <= day[2]:
            versions.setdefault(v.campaign_member_id, []).append(v)
    later = {v.campaign_member_id for v in world.member_versions if v.available_date > day[2]}
    upgraded = [
        sorted(vs, key=lambda v: v.last_modified_date)
        for mid, vs in sorted(versions.items())
        if mid not in later and len({v.member_status for v in vs}) > 1
    ][:5]
    stale_rows = [
        {
            "campaign_member_id": vs[0].campaign_member_id,
            "campaign_id": vs[0].campaign_id,
            "lead_id": vs[0].lead_id,
            "member_status": vs[0].member_status,
            "touch_date": vs[0].touch_date,
            "created_date": vs[0].created_date,
            "last_modified_date": vs[0].last_modified_date,
        }
        for vs in upgraded
    ]
    result.facts["stale"] = {vs[0].campaign_member_id: vs[-1].member_status for vs in upgraded}
    d3 = feed.extract(day[3], day[2])
    d3["raw_campaign_members"] += stale_rows
    deliver(3, "stale re-delivery", d3)

    # day 4: corrections.
    campaigns = {c.campaign_id: c for c in world.campaigns}
    single = [
        vs[0]
        for mid, vs in sorted(versions.items())
        if mid not in later and len(vs) == 1 and vs[0].last_modified_date < day[4]
    ]
    touch_fix = [
        v for v in single if (v.touch_date - campaigns[v.campaign_id].start_date).days >= 3
    ][:3]
    campaign_fix = [v for v in single if v not in touch_fix][:2]
    corrections = []
    expected_corrections = {}
    for v in touch_fix:
        new_touch = v.touch_date - timedelta(days=2)
        corrections.append(
            {**_member_row(v), "touch_date": new_touch, "last_modified_date": day[4]}
        )
        expected_corrections[v.campaign_member_id] = ("touch_date", new_touch)
    for v in campaign_fix:
        candidates = [c.campaign_id for c in world.campaigns if c.campaign_id != v.campaign_id]
        in_window = [
            c.campaign_id
            for c in world.campaigns
            if c.campaign_id != v.campaign_id and c.start_date <= v.touch_date <= c.end_date
        ]
        other = (in_window or candidates)[0]
        corrections.append({**_member_row(v), "campaign_id": other, "last_modified_date": day[4]})
        expected_corrections[v.campaign_member_id] = ("campaign_id", other)
    result.facts["member_corrections"] = expected_corrections

    budget_campaign = world.campaigns[0]
    new_budget = round(budget_campaign.budget_usd * 1.25, 2)
    feed.correct(
        day[4],
        "raw_campaigns",
        "campaign_id",
        budget_campaign.campaign_id,
        {"budget_usd": new_budget},
        bump=True,
    )
    closed = [
        lead.opportunity
        for lead in world.leads
        if lead.opportunity is not None
        and lead.opportunity.actual_close_date < day[0]
        and lead.opportunity.amount_revised_date is None
    ]
    silent_opp = closed[0]
    feed.correct(
        day[4],
        "raw_opportunities",
        "opportunity_id",
        silent_opp.opportunity_id,
        {"amount_usd": round(silent_opp.amount_usd * 1.1, 2)},
        bump=False,
    )
    result.facts["budget_correction"] = (budget_campaign.campaign_id, new_budget)
    result.facts["silent_opportunity"] = silent_opp.opportunity_id
    d4 = feed.extract(day[4], day[3])
    d4["raw_campaign_members"] += corrections
    deliver(4, "corrections", d4)

    # day 5 is missed; day 6 arrives without it.
    d5 = feed.extract(day[5], day[4])
    result.facts["backfill_members"] = sorted(
        {r["campaign_member_id"] for r in d5["raw_campaign_members"]}
    )
    deliver(6, "daily (day 5 missing)", feed.extract(day[6], day[5]))

    # day 7: breaking schema change, then the corrected file.
    d7 = feed.extract(day[7], day[6])

    def rename_amount(data: Rows) -> None:
        for row in data["raw_opportunities"]:
            row["amount"] = row.pop("amount_usd")

    deliver(7, "schema change (renamed column)", mutate(d7, rename_amount), expect="failed")
    deliver(7, "retry after schema fix", d7)

    # day 8: an unmapped channel label fails dbt tests after the incremental
    # model and snapshots ran; then the corrected file.
    d8 = feed.extract(day[8], day[7])

    def relabel(data: Rows) -> None:
        data["raw_campaigns"][0]["channel"] = "TikTok Ads"

    deliver(8, "unmapped channel (dbt fails)", mutate(d8, relabel), expect="failed")
    deliver(8, "retry after channel fix", d8)

    # day 9: additive column and malformed rows.
    d9 = feed.extract(day[9], day[8])

    def drift_and_junk(data: Rows) -> None:
        for row in data["raw_campaign_members"]:
            row["utm_source"] = "newsletter"
        template = dict(data["raw_campaign_members"][0] if data["raw_campaign_members"] else {})
        data["raw_campaign_members"].append({**template, "campaign_member_id": None})
        data["raw_campaign_members"].append(
            {**template, "campaign_member_id": 10_000_000, "touch_date": "31/12/2026"}
        )

    result.facts["day9_members"] = len(d9["raw_campaign_members"])
    deliver(9, "additive column + malformed rows", mutate(d9, drift_and_junk))

    # The day-5 file finally arrives at noon on day 10, after the day-9 load.
    deliver(5, "late backfill of day 5", d5, loaded_at=datetime.combine(day[10], time(12)))

    # day 10: loaded, not built.
    deliver(
        10,
        "load only (orchestrator outage)",
        feed.extract(day[10], day[9]),
        expect="loaded",
        build=False,
    )

    # day 11: bad foreign key (and a malformed row, quarantined) -> dbt
    # fails and everything is rolled back; then the corrected retry. One
    # opportunity is hard-deleted in the CRM from day 11.
    open_opps = [
        lead.opportunity
        for lead in world.leads
        if lead.opportunity is not None
        and lead.opportunity.created_date < day[0]
        and lead.opportunity.opportunity_id != silent_opp.opportunity_id
    ]
    deleted_opp = open_opps[-1].opportunity_id
    feed.delete(day[11], "raw_opportunities", "opportunity_id", deleted_opp)
    result.facts["deleted_opportunity"] = deleted_opp
    d11 = feed.extract(day[11], day[10])

    def orphan(data: Rows) -> None:
        template = (
            dict(data["raw_campaign_members"][0])
            if data["raw_campaign_members"]
            else {
                "lead_id": world.leads[0].lead_id,
                "member_status": "Sent",
                "touch_date": day[11],
                "created_date": day[11],
                "last_modified_date": day[11],
            }
        )
        data["raw_campaign_members"].append(
            {**template, "campaign_member_id": 20_000_000, "campaign_id": 9999}
        )
        # Plus one malformed row: its quarantine record must be rolled back
        # with the rest of the failed delivery.
        data["raw_campaign_members"].append(
            {**template, "campaign_member_id": 20_000_001, "touch_date": "not a date"}
        )

    deliver(11, "unknown campaign id (dbt fails)", mutate(d11, orphan), expect="failed")
    deliver(11, "retry after fixing campaign id", d11)

    # day 12: the process dies after loading; the next start recovers.
    d12 = feed.extract(day[12], day[11])
    before = state_digest(db_path)
    crashed_id = _simulate_crash(db_path, Delivery(day[12], d12, label="crash after load"))
    pipeline = Pipeline(db_path, summary_dir=summary_dir)  # restart -> recovery
    crash = Step(12, "crash after load", "crash", state_preserved=state_digest(db_path) == before)
    result.facts["crashed_run_id"] = crashed_id
    result.steps.append(crash)
    deliver(12, "re-delivery after crash", d12)

    result.reconciliation = pipeline.reconcile()
    return result


def _member_row(v: Any) -> dict[str, Any]:
    return {
        "campaign_member_id": v.campaign_member_id,
        "campaign_id": v.campaign_id,
        "lead_id": v.lead_id,
        "member_status": v.member_status,
        "touch_date": v.touch_date,
        "created_date": v.created_date,
        "last_modified_date": v.last_modified_date,
    }


def _simulate_crash(db_path: Path, delivery: Delivery) -> str:
    """Do what Pipeline.process does up to the load, then stop (no build,
    no commit): the state a killed process leaves behind."""
    from campaign_attribution.pipeline import RunSummary

    run_id = "crashed0001"
    con = duckdb.connect(str(db_path))
    try:
        s = RunSummary(run_id=run_id, extract_date=delivery.extract_date, label=delivery.label)
        _record(con, s, datetime.now())
        checkpoint(con, run_id)
        load_extract(
            con,
            delivery.data,
            delivery.extract_date,
            loaded_at=delivery.load_time(),
            load_id=run_id,
        )
    finally:
        con.close()
    return run_id


def describe(result: ScenarioResult) -> str:
    lines = ["| day | delivery | expected | outcome | state restored |", "|---|---|---|---|---|"]
    for s in result.steps:
        outcome = s.summary.status if s.summary else "crashed (recovered on restart)"
        restored = "" if s.state_preserved is None else ("yes" if s.state_preserved else "NO")
        lines.append(f"| {s.day} | {s.label} | {s.expect} | {outcome} | {restored} |")
    lines.append("")
    lines.append(f"Incremental vs full refresh mismatching rows: {result.reconciliation}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default="scenarios.duckdb")
    add_generator_args(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    configure_logging(args.verbose)
    db = Path(args.db)
    for p in (db, db.with_suffix(db.suffix + ".wal")):
        p.unlink(missing_ok=True)
    result = run_scenarios(db, simulate_world(config_from_args(args)))
    print(describe(result))
    con = duckdb.connect(str(db))
    try:
        failed = con.execute(
            f"select count(*) from {MONITORING_SCHEMA}.pipeline_runs where status = 'failed'"
        ).fetchall()[0][0]
    finally:
        con.close()
    ok = all(
        (s.summary.status in ("success", "warning") if s.expect == "success" else True)
        and (
            s.summary.status == s.expect if s.summary and s.expect in ("failed", "loaded") else True
        )
        and s.state_preserved is not False
        for s in result.steps
    ) and not any(result.reconciliation.values())
    print(f"{failed} failed runs recorded; all expectations met: {ok}")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
