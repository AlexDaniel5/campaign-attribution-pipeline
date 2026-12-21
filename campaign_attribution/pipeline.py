"""Run the pipeline as a recurring job: extract -> load -> dbt build -> monitor.

    python -m campaign_attribution.pipeline --db warehouse.duckdb --extracts 4

simulates a sequence of CRM extracts ``--interval-days`` apart ending on
the snapshot date. For each extract it:

  1. renders and loads the extract (full-state tables replaced, the
     campaign-member change feed appended);
  2. runs ``dbt build`` with ``as_of_date`` set to the extract date, so
     snapshots record history and int_campaign_touches runs incrementally;
  3. records execution metrics (per-node status and timing, failures with
     their messages) in the ``monitoring`` schema;
  4. computes data-quality metrics and attribution shares, compares them
     with the previous run, and raises warnings for threshold breaches and
     unexpected attribution drift;
  5. writes a Markdown run summary to ``target/pipeline_runs/``.

A failed dbt build stops the run after its failures are recorded and
summarised, so the cause is visible without digging through dbt logs.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb

from campaign_attribution.build_warehouse import (
    add_generator_args,
    config_from_args,
    configure_logging,
)
from campaign_attribution.extract import render_extract
from campaign_attribution.generator import World, simulate_world
from campaign_attribution.loader import create_schema, load_extract

log = logging.getLogger("campaign_attribution.pipeline")

REPO_ROOT = Path(__file__).resolve().parents[1]
MONITORING_SCHEMA = "monitoring"

# Thresholds for run-over-run checks. Attribution shares are campaign shares
# of credited pipeline under one model (0-1).
DRIFT_WARN_THRESHOLD = 0.05  # a campaign's share moves by > 5 percentage points
UNATTRIBUTED_WARN_THRESHOLD = 0.35  # > 35% of pipeline has no campaign touch


class PipelineError(RuntimeError):
    """A pipeline step failed; the message says which and why."""


@dataclass
class Check:
    name: str
    status: str  # pass | warn | fail
    detail: str


@dataclass
class RunSummary:
    run_id: str
    extract_date: date
    status: str = "running"
    load_counts: dict[str, int] = field(default_factory=dict)
    timings: dict[str, float] = field(default_factory=dict)
    dbt_counts: dict[str, int] = field(default_factory=dict)
    failures: list[dict[str, str]] = field(default_factory=list)
    slowest_nodes: list[tuple[str, float]] = field(default_factory=list)
    metrics: dict[str, float] = field(default_factory=dict)
    checks: list[Check] = field(default_factory=list)
    drift: list[dict[str, Any]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# dbt
# ---------------------------------------------------------------------------


def run_dbt(args: list[str], db_path: Path) -> Any:
    """Invoke dbt in-process against ``db_path``; returns the dbtRunnerResult."""
    from dbt.cli.main import dbtRunner

    os.environ["DUCKDB_PATH"] = str(db_path)
    os.environ.setdefault("DBT_PROFILES_DIR", str(REPO_ROOT))
    cwd = Path.cwd()
    os.chdir(REPO_ROOT)  # Python models import the package via module_paths: ["."]
    try:
        return dbtRunner().invoke(
            [*args, "--project-dir", str(REPO_ROOT), "--profiles-dir", str(REPO_ROOT)]
        )
    finally:
        os.chdir(cwd)


def dbt_failures(res: Any) -> list[dict[str, str]]:
    """Failed/errored nodes of a dbtRunnerResult as short readable dicts."""
    failures = []
    for r in list(getattr(res.result, "results", None) or []):
        status = str(r.status).split(".")[-1].lower()
        if status in {"error", "fail"}:
            failures.append(
                {
                    "node": r.node.unique_id,
                    "status": status,
                    "message": (r.message or "").strip()[:500],
                    "file": getattr(r.node, "original_file_path", ""),
                }
            )
    if not failures and res.exception is not None:
        failures.append(
            {"node": "dbt", "status": "error", "message": str(res.exception), "file": ""}
        )
    return failures


def describe_failures(res: Any) -> str:
    return "; ".join(f"{f['node']}: {f['message']}" for f in dbt_failures(res)) or "unknown error"


def _ensure_deps(db_path: Path) -> None:
    if not (REPO_ROOT / "dbt_packages" / "dbt_utils").exists():
        log.info("installing dbt packages")
        res = run_dbt(["deps", "--quiet"], db_path)
        if not res.success:
            raise PipelineError(f"dbt deps failed: {res.exception}")


def _summarise_dbt(summary: RunSummary, res: Any) -> None:
    results = list(getattr(res.result, "results", None) or [])
    counts: dict[str, int] = {}
    for r in results:
        status = str(r.status).split(".")[-1].lower()
        counts[status] = counts.get(status, 0) + 1
    summary.dbt_counts = counts
    timings = [(r.node.unique_id, float(r.execution_time or 0.0)) for r in results]
    summary.slowest_nodes = sorted(timings, key=lambda t: -t[1])[:5]
    summary.failures.extend(dbt_failures(res))


# ---------------------------------------------------------------------------
# Monitoring
# ---------------------------------------------------------------------------

_MONITORING_DDL = {
    "pipeline_runs": """
        run_id VARCHAR, extract_date DATE, status VARCHAR, started_at TIMESTAMP,
        load_seconds DOUBLE, dbt_seconds DOUBLE, dbt_nodes INTEGER,
        dbt_failures INTEGER, warnings INTEGER, metrics_json VARCHAR
    """,
    "dbt_node_results": """
        run_id VARCHAR, node_id VARCHAR, status VARCHAR, message VARCHAR
    """,
    "attribution_share_history": """
        run_id VARCHAR, extract_date DATE, attribution_model VARCHAR,
        campaign_id INTEGER, pipeline_share DOUBLE
    """,
}


def _metrics(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    """Data-quality and volume metrics read from the built warehouse."""
    q = {
        "raw_member_rows": "select count(*) from raw.raw_campaign_members",
        "touches": "select count(*) from intermediate.int_campaign_touches",
        "duplicate_touch_ids": (
            "select count(*) - count(distinct campaign_member_id) "
            "from intermediate.int_campaign_touches"
        ),
        "late_touches": (
            "select count(*) from intermediate.int_campaign_touches where sync_lag_days > 3"
        ),
        "leads": "select count(*) from staging.stg_leads",
        "leads_missing_source": "select count(*) from staging.stg_leads where lead_source is null",
        "opportunities": "select count(*) from staging.stg_opportunities",
        "unmapped_channels": "select count(*) from staging.stg_campaigns where channel is null",
        "pipeline_usd": "select coalesce(sum(pipeline_usd), 0) from marts.fct_attribution_coverage",
        "unattributed_pipeline_share": (
            "select coalesce(sum(unattributed_pipeline_usd) / nullif(sum(pipeline_usd), 0), 0) "
            "from marts.fct_attribution_coverage"
        ),
        "snapshot_opportunity_versions": "select count(*) from snapshots.snp_opportunities",
    }
    return {k: float(con.execute(sql).fetchall()[0][0]) for k, sql in q.items()}


def _checks(metrics: dict[str, float], previous: dict[str, float] | None) -> list[Check]:
    checks = []

    def add(name: str, ok: bool, detail: str, severity: str = "warn") -> None:
        checks.append(Check(name, "pass" if ok else severity, detail))

    add(
        "unattributed pipeline share",
        metrics["unattributed_pipeline_share"] <= UNATTRIBUTED_WARN_THRESHOLD,
        f"{metrics['unattributed_pipeline_share']:.1%} of pipeline has no campaign touch "
        f"(warn above {UNATTRIBUTED_WARN_THRESHOLD:.0%})",
    )
    add(
        "unmapped channel labels",
        metrics["unmapped_channels"] == 0,
        f"{metrics['unmapped_channels']:.0f} campaigns have a channel label missing from "
        "seeds/channel_mapping.csv",
        "fail",
    )
    add(
        "member feed deduplication",
        metrics["duplicate_touch_ids"] == 0,
        f"{metrics['raw_member_rows']:.0f} raw member versions collapsed into "
        f"{metrics['touches']:.0f} touches; {metrics['duplicate_touch_ids']:.0f} "
        "campaign_member_ids appear more than once in int_campaign_touches",
        "fail",
    )
    if previous:
        for table in ("leads", "opportunities", "touches"):
            add(
                f"{table} did not shrink",
                metrics[table] >= previous.get(table, 0),
                f"{previous.get(table, 0):.0f} -> {metrics[table]:.0f} "
                "(full-state CRM objects should only grow)",
                "fail",
            )
    return checks


def _drift(con: duckdb.DuckDBPyConnection, run_id: str, extract_date: date) -> list[dict[str, Any]]:
    """Campaign share changes vs the previous successful run, above the drift
    threshold. Call only for runs that passed: their shares become the next
    run's baseline. A campaign absent from the previous run (created since)
    counts as a previous share of 0."""
    con.execute(
        f"""
        insert into {MONITORING_SCHEMA}.attribution_share_history
        select ?, ?, attribution_model, campaign_id, coalesce(pipeline_share_of_model, 0)
        from marts.fct_campaign_attribution_roi
        """,
        [run_id, extract_date],
    )
    rows = con.execute(
        f"""
        with runs as (
            select distinct run_id, extract_date
            from {MONITORING_SCHEMA}.attribution_share_history
        ),
        previous_run as (
            select run_id from runs where extract_date < ?
            order by extract_date desc limit 1
        )
        select cur.attribution_model, cur.campaign_id,
               coalesce(prev.pipeline_share, 0) as previous_share,
               cur.pipeline_share as current_share
        from {MONITORING_SCHEMA}.attribution_share_history as cur
        left join {MONITORING_SCHEMA}.attribution_share_history as prev
          on prev.run_id = (select run_id from previous_run)
         and cur.attribution_model = prev.attribution_model
         and cur.campaign_id = prev.campaign_id
        where cur.run_id = ?
          and exists (select 1 from previous_run)
          and abs(cur.pipeline_share - coalesce(prev.pipeline_share, 0)) > ?
        order by abs(cur.pipeline_share - coalesce(prev.pipeline_share, 0)) desc
        """,
        [extract_date, run_id, DRIFT_WARN_THRESHOLD],
    ).fetchall()
    return [
        {"attribution_model": m, "campaign_id": c, "previous_share": p, "current_share": s}
        for m, c, p, s in rows
    ]


def _resume_point(con: duckdb.DuckDBPyConnection) -> date | None:
    """The last committed extract date: new extracts must come after it.

    If the newest loaded extract's only pipeline runs failed (the load
    succeeded but dbt or the checks did not), its slice of the append-only
    member feed is removed so the same extract can be loaded again. A
    warehouse loaded outside the pipeline (no runs recorded) is left as is.
    """
    latest = con.execute("select max(_extract_date) from raw.raw_campaign_members").fetchall()[0][0]
    if latest is None:
        return None
    statuses = {
        r[0]
        for r in con.execute(
            f"select status from {MONITORING_SCHEMA}.pipeline_runs where extract_date = ?",
            [latest],
        ).fetchall()
    }
    if statuses == {"failed"}:
        log.warning("extract %s failed previously: removing its member rows to retry it", latest)
        con.execute("delete from raw.raw_campaign_members where _extract_date = ?", [latest])
        return con.execute("select max(_extract_date) from raw.raw_campaign_members").fetchall()[0][
            0
        ]
    return latest


def _previous_metrics(con: duckdb.DuckDBPyConnection, extract_date: date) -> dict | None:
    rows = con.execute(
        f"""
        select metrics_json from {MONITORING_SCHEMA}.pipeline_runs
        where extract_date < ? and status != 'failed'
        order by extract_date desc limit 1
        """,
        [extract_date],
    ).fetchall()
    return json.loads(rows[0][0]) if rows else None


def _record(con: duckdb.DuckDBPyConnection, s: RunSummary, started: float) -> None:
    con.execute(
        f"insert into {MONITORING_SCHEMA}.pipeline_runs values (?, ?, ?, to_timestamp(?), "
        "?, ?, ?, ?, ?, ?)",
        [
            s.run_id,
            s.extract_date,
            s.status,
            started,
            s.timings.get("load", 0.0),
            s.timings.get("dbt", 0.0),
            sum(s.dbt_counts.values()),
            len(s.failures),
            sum(c.status == "warn" for c in s.checks) + len(s.drift),
            json.dumps(s.metrics),
        ],
    )
    for f in s.failures:
        con.execute(
            f"insert into {MONITORING_SCHEMA}.dbt_node_results values (?, ?, ?, ?)",
            [s.run_id, f["node"], f["status"], f["message"]],
        )


def render_summary(s: RunSummary) -> str:
    lines = [
        f"# Pipeline run {s.run_id} - extract {s.extract_date}: {s.status.upper()}",
        "",
        "## Load",
        *[f"- {t}: {n:,} rows" for t, n in s.load_counts.items()],
        "",
        "## Execution",
        *[f"- {step}: {sec:.1f}s" for step, sec in s.timings.items()],
        f"- dbt nodes: {', '.join(f'{k}={v}' for k, v in sorted(s.dbt_counts.items()))}",
        "- slowest nodes: "
        + ", ".join(f"{n.split('.')[-1]} ({t:.2f}s)" for n, t in s.slowest_nodes),
    ]
    if s.failures:
        lines += ["", "## Failures"]
        for f in s.failures:
            lines += [f"- **{f['node']}** ({f['status']}, {f['file']}): {f['message']}"]
    if s.metrics:
        lines += ["", "## Data quality and volume"]
        lines += [
            f"- {k}: {v:.1%}" if k.endswith("_share") else f"- {k}: {v:,.0f}"
            for k, v in s.metrics.items()
        ]
    if s.checks:
        lines += ["", "## Checks"]
        lines += [f"- [{c.status.upper()}] {c.name}: {c.detail}" for c in s.checks]
    if s.drift:
        lines += [
            "",
            f"## Attribution drift (share moved > {DRIFT_WARN_THRESHOLD * 100:.0f} points)",
        ]
        lines += [
            f"- {d['attribution_model']} campaign {d['campaign_id']}: "
            f"{d['previous_share']:.1%} -> {d['current_share']:.1%}"
            for d in s.drift[:20]
        ]
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def extract_schedule(as_of: date, extracts: int, interval_days: int) -> list[date]:
    if extracts < 1:
        raise ValueError("extracts must be >= 1")
    return [as_of - timedelta(days=interval_days * i) for i in reversed(range(extracts))]


def run_pipeline(
    db_path: Path,
    world: World,
    extract_dates: list[date],
    *,
    summary_dir: Path | None = None,
    dbt_select: list[str] | None = None,
) -> list[RunSummary]:
    """Load each extract in order and build; returns one summary per run."""
    db_path = Path(db_path).resolve()
    summary_dir = summary_dir or REPO_ROOT / "target" / "pipeline_runs"
    summary_dir.mkdir(parents=True, exist_ok=True)
    _ensure_deps(db_path)

    con = duckdb.connect(str(db_path))
    create_schema(con)
    con.execute(f"create schema if not exists {MONITORING_SCHEMA}")
    for table, ddl in _MONITORING_DDL.items():
        con.execute(f"create table if not exists {MONITORING_SCHEMA}.{table} ({ddl})")
    try:
        since = _resume_point(con)
    finally:
        con.close()

    summaries = []
    for d in sorted(extract_dates):
        if since is not None and d <= since:
            raise PipelineError(f"extract {d} is not after the last loaded extract {since}")
        s = RunSummary(run_id=uuid.uuid4().hex[:12], extract_date=d)
        started = time.time()
        log.info("run %s: extract %s", s.run_id, d)

        t0 = time.perf_counter()
        data = render_extract(world, d, since=since)
        if d == world.config.as_of:
            data["sim_campaign_ground_truth"] = world.ground_truth
        con = duckdb.connect(str(db_path))
        try:
            s.load_counts = load_extract(con, data, d)
        except Exception as err:  # the load is transactional: nothing was appended
            s.status = "failed"
            s.failures.append({"node": "load", "status": "error", "message": str(err), "file": ""})
            _record(con, s, started)
            raise PipelineError(f"loading extract {d} failed: {err}") from err
        finally:
            con.close()
        s.timings["load"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        args = ["build", "--vars", json.dumps({"as_of_date": d.isoformat()}), "--quiet"]
        if dbt_select:
            args += ["--select", *dbt_select]
        res = run_dbt(args, db_path)
        s.timings["dbt"] = time.perf_counter() - t0
        _summarise_dbt(s, res)
        log.info("dbt build finished in %.1fs: %s", s.timings["dbt"], s.dbt_counts or "no results")

        con = duckdb.connect(str(db_path))
        try:
            if res.success:
                previous = _previous_metrics(con, d)
                s.metrics = _metrics(con)
                s.checks = _checks(s.metrics, previous)
                failed = any(c.status == "fail" for c in s.checks)
                if not failed:  # a failed run must not become the drift baseline
                    s.drift = _drift(con, s.run_id, d)
                warned = any(c.status == "warn" for c in s.checks) or bool(s.drift)
                s.status = "failed" if failed else "warning" if warned else "success"
            else:
                s.status = "failed"
            _record(con, s, started)
        finally:
            con.close()

        report = render_summary(s)
        (summary_dir / f"run_{d.isoformat()}_{s.run_id}.md").write_text(report)
        for c in s.checks:
            (log.info if c.status == "pass" else log.warning)("check %s: %s", c.name, c.detail)
        if s.drift:
            log.warning(
                "%d campaign shares drifted by more than %.0f points",
                len(s.drift),
                DRIFT_WARN_THRESHOLD * 100,
            )
        summaries.append(s)
        if s.status == "failed":
            reasons = "; ".join(f"{f['node']}: {f['message']}" for f in s.failures) or "; ".join(
                c.detail for c in s.checks if c.status == "fail"
            )
            raise PipelineError(f"run {s.run_id} for extract {d} failed: {reasons}")
        since = d
    return summaries


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", "warehouse.duckdb"))
    parser.add_argument("--extracts", type=int, default=4, help="Number of extracts to run.")
    parser.add_argument("--interval-days", type=int, default=30, help="Days between extracts.")
    parser.add_argument(
        "--fresh", action="store_true", help="Delete the database first (start from nothing)."
    )
    add_generator_args(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    configure_logging(args.verbose)

    db_path = Path(args.db)
    if args.fresh:
        for p in (db_path, db_path.with_suffix(db_path.suffix + ".wal")):
            p.unlink(missing_ok=True)
    cfg = config_from_args(args)
    log.info("simulating world: %s", dataclasses.asdict(cfg))
    world = simulate_world(cfg)
    dates = extract_schedule(cfg.as_of, args.extracts, args.interval_days)
    try:
        summaries = run_pipeline(db_path, world, dates)
    except PipelineError as err:
        log.error("%s", err)
        raise SystemExit(1) from err
    for s in summaries:
        print(
            f"{s.extract_date}  {s.status:<8} run {s.run_id}  "
            f"load {s.timings['load']:.1f}s  dbt {s.timings['dbt']:.1f}s"
        )
    print(f"Run summaries: {REPO_ROOT / 'target' / 'pipeline_runs'}")


if __name__ == "__main__":
    main()
