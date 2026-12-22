"""Run the pipeline as a recurring production job.

    python -m campaign_attribution.pipeline --db warehouse.duckdb --extracts 14 --interval-days 1

processes a sequence of CRM deliveries (daily by default) ending on the
simulation's snapshot date. Every delivery goes through the same steps:

  1. checkpoint   copy every stateful relation (full-state raw tables,
                  snapshots, the incremental touch table) so the run can be
                  undone exactly;
  2. load         validate and load the extract in one transaction
                  (campaign_attribution.loader): schema drift, row
                  quarantine, stale full-state guard;
  3. build        ``dbt build`` (unit tests excluded: they run in CI) with
                  ``as_of_date`` = the newest full-state extract loaded;
  4. check        data-quality and volume checks, feed statistics (new,
                  updated, corrected, duplicate and stale member rows),
                  full-state change statistics (including corrections made
                  without bumping last_modified_date), attribution drift;
  5. commit or roll back
                  on success the checkpoint is dropped; on any failure
                  (load error, failed dbt node, failed check) the failing
                  rows are sampled for the run summary, then the checkpoint
                  is restored, the load's feed rows are deleted and the
                  derived models are rebuilt, so the warehouse is exactly
                  as it was before the delivery and a corrected file can
                  simply be delivered again;
  6. record       one row in monitoring.pipeline_runs, the failed nodes,
                  the attribution shares of successful runs (the drift
                  baseline), and a Markdown run summary in
                  target/pipeline_runs/.

A process that dies mid-run leaves its checkpoint behind; the next start
restores it before doing anything else (crash recovery). Checkpoint and
restore are single transactions, so a process killed while taking or
restoring a checkpoint leaves either the old or the new state, never a
mix; a checkpoint whose copies are missing is refused rather than
half-restored.

Guards against operational mistakes:

  * one process at a time: every run holds an exclusive lock on
    ``<warehouse>.lock``. Without it a second process (an overlapping cron
    run) would take the first one's checkpoint for a crash and restore it
    under the running job. The lock is released by the OS when the process
    dies, so a crash never leaves the warehouse locked.
  * no silent gaps in the member feed: a delivery that says which window
    its feed covers (``Delivery.feed_since``) records it, and every run
    checks the committed windows for holes. A hole (a day whose file never
    arrived, or whose delivery failed, was rolled back and was not sent
    again) is a ``feed_continuity`` warning on every run, in the run
    summary and in the ops report, until a delivery covering it commits.
    Processing does not stop (a late file is a normal backfill, see
    int_campaign_touches), but those member rows cannot go missing
    unnoticed: no later full-state extract would bring them back.

``campaign_attribution.scenarios`` drives this module through late,
duplicate, corrected, out-of-order, backfilled, malformed and failing
deliveries; ``campaign_attribution.ops_report`` summarises the history.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from datetime import time as dtime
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
from campaign_attribution.loader import (
    APPEND_ONLY_TABLES,
    PRIMARY_KEYS,
    RAW_SCHEMA,
    REJECTED_TABLE,
    SIMULATION_DDL,
    SIMULATION_SCHEMA,
    TABLE_DDL,
    LandedFile,
    LoadError,
    LoadResult,
    create_schema,
    load_extract,
)

log = logging.getLogger("campaign_attribution.pipeline")

REPO_ROOT = Path(__file__).resolve().parents[1]
MONITORING_SCHEMA = "monitoring"
CHECKPOINT_SCHEMA = "pipeline_checkpoint"

# Thresholds for run-over-run checks. Attribution shares are campaign shares
# of credited pipeline under one model (0-1).
DRIFT_WARN_THRESHOLD = 0.05  # a campaign's share moves by > 5 percentage points
UNATTRIBUTED_WARN_THRESHOLD = 0.35  # > 35% of pipeline has no campaign touch
REJECTED_WARN_THRESHOLD = 0  # any quarantined row is worth a look

# Relations whose contents cannot be rebuilt from the raw feed alone: the
# full-state raw tables (replaced by each load), the simulation table,
# snapshots (history) and incremental models (their own previous state).
# python_tests/test_production_scenarios.py checks this list against the
# dbt manifest so a new snapshot or incremental model cannot be forgotten.
STATEFUL_RELATIONS: tuple[str, ...] = (
    *(f"{RAW_SCHEMA}.{t}" for t in TABLE_DDL if t not in APPEND_ONLY_TABLES),
    *(f"{SIMULATION_SCHEMA}.{t}" for t in SIMULATION_DDL),
    "snapshots.snp_opportunities",
    "snapshots.snp_campaigns",
    "intermediate.int_campaign_touches",
)
FEED_TABLE = f"{RAW_SCHEMA}.raw_campaign_members"


class PipelineError(RuntimeError):
    """A pipeline step failed; the message says which and why."""


class WarehouseBusyError(PipelineError):
    """Another pipeline process is working on the same warehouse."""


def connect(db_path: Path, wait_s: float = 10.0) -> duckdb.DuckDBPyConnection:
    """Open the warehouse, waiting up to ``wait_s`` for a reader to let go.

    DuckDB locks the file per process: while a reader (the dashboard, a
    notebook) holds a connection, this process cannot open it. Readers here
    hold connections for one query, so a short wait is enough; a reader that
    keeps the file open longer makes the run fail before it changes anything.
    """
    deadline = time.monotonic() + wait_s
    while True:
        try:
            return duckdb.connect(str(db_path))
        except duckdb.IOException as err:
            if "lock" not in str(err).lower() or time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


@contextlib.contextmanager
def warehouse_lock(db_path: Path) -> Iterator[None]:
    """Hold an exclusive, non-blocking OS lock on ``<db>.lock``.

    An advisory lock on a side file, not on the DuckDB file: dbt and the
    pipeline open and close their own connections during a run, and
    another process could otherwise slip in between them. The OS releases
    the lock when the holder exits, crashed or not.
    """
    path = db_path.with_name(db_path.name + ".lock")
    fh = open(path, "a+")  # noqa: SIM115 - closed in finally, which releases the lock
    try:
        try:
            if os.name == "nt":  # pragma: no cover - exercised on Windows only
                import msvcrt

                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as err:
            raise WarehouseBusyError(
                f"another pipeline process is working on {db_path.name} (lock {path.name} is "
                "held). Runs must not overlap; wait for it to finish or check for a hung job."
            ) from err
        yield
    finally:
        fh.close()


@dataclass
class Check:
    name: str
    status: str  # pass | warn | fail
    detail: str


@dataclass
class Delivery:
    """One file drop from the CRM: an extract for a business date.

    ``loaded_at`` is the (simulated) time it reaches the warehouse; by
    default 06:00 on the day after the extract date, like a nightly job.
    ``build`` = False loads without running dbt (an orchestrator outage);
    the next build picks the rows up.
    ``feed_since``: the member feed holds the rows that became available
    after this date, up to ``extract_date`` (an incremental export's
    cursor); None = the whole feed up to ``extract_date`` (an initial load
    or a full re-export). Used to detect gaps in the feed.
    ``max_deleted_share``: overrides the loader's truncation guard for a
    delivery that really deletes many CRM records.
    """

    extract_date: date
    data: dict[str, list[dict[str, Any]] | LandedFile]
    loaded_at: datetime | None = None
    label: str = "daily"
    build: bool = True
    feed_since: date | None = None
    max_deleted_share: float | None = None

    def load_time(self) -> datetime:
        return self.loaded_at or datetime.combine(self.extract_date + timedelta(days=1), dtime(6))


@dataclass
class RunSummary:
    run_id: str
    extract_date: date
    label: str = "daily"
    status: str = "running"
    as_of_date: date | None = None
    loaded_at: datetime | None = None
    load: LoadResult | None = None
    timings: dict[str, float] = field(default_factory=dict)
    dbt_counts: dict[str, int] = field(default_factory=dict)
    failures: list[dict[str, Any]] = field(default_factory=list)
    slowest_nodes: list[tuple[str, float]] = field(default_factory=list)
    metrics: dict[str, float] = field(default_factory=dict)
    checks: list[Check] = field(default_factory=list)
    drift: list[dict[str, Any]] = field(default_factory=list)
    rolled_back: bool = False
    error: str | None = None
    feed_since: date | None = None

    @property
    def load_counts(self) -> dict[str, int]:
        return self.load.rows_loaded if self.load else {}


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


def run_dbt_subprocess(args: list[str], db_path: Path, work_dir: Path) -> None:
    """Run dbt in a child process against ``db_path``.

    For work on a COPY of the warehouse (reconciliation, dashboard what-ifs):
    in-process dbt keeps its database files open for the life of the
    process, and DuckDB allows one handle per file per process. Raises
    PipelineError with dbt's output tail on failure.
    """
    proc = subprocess.run(
        [
            sys.executable, "-m", "dbt.cli.main", *args, "--quiet",
            "--project-dir", str(REPO_ROOT), "--profiles-dir", str(REPO_ROOT),
            "--target-path", str(work_dir / "target"), "--log-path", str(work_dir),
        ],
        cwd=REPO_ROOT,
        env={**os.environ, "DUCKDB_PATH": str(db_path)},
        capture_output=True,
        text=True,
        check=False,
    )  # fmt: skip
    if proc.returncode != 0:
        raise PipelineError(f"dbt {args[0]} failed: {(proc.stdout + proc.stderr)[-2000:]}")


# What to look at when a dbt test of this kind fails. Matched against the
# test's unique_id; the first match wins.
FAILURE_HINTS: list[tuple[str, str]] = [
    (
        r"relationships_stg_campaign_members_campaign_id",
        "Campaign members reference campaigns that are not in raw_campaigns: the "
        "campaigns extract is incomplete, late, or the member feed carries a bad id. "
        "Compare the failing campaign_ids with raw.raw_campaigns.",
    ),
    (
        r"not_null_stg_campaigns_channel",
        "A campaign's channel label is not in seeds/channel_mapping.csv. If the "
        "channel is new and legitimate, add a row for it (channel and channel_group) "
        "and re-run; otherwise correct the label in the CRM.",
    ),
    (
        r"relationships_.*",
        "A foreign key points to a missing parent row: check that the parent "
        "extract was delivered complete for the same date.",
    ),
    (
        r"source_(unique|not_null)_raw_",
        "Duplicate or missing primary keys in a full-state extract: the export was "
        "probably appended twice or truncated. Re-deliver a clean file.",
    ),
    (
        r"accepted_values_.*",
        "A new category value arrived upstream. If it is legitimate, add it to "
        "CATEGORIES in campaign_attribution/profiles.py and the accepted_values list "
        "(or map it in staging); otherwise fix the source record.",
    ),
    (
        r"accepted_range_.*",
        "Values outside their valid range (e.g. a negative amount or budget): inspect "
        "the failing rows in the raw table and correct them at the source.",
    ),
    (
        r"(credit_sums_to_one|reconciles_to_pipeline|assert_campaign_roi_reconciles)",
        "Attribution no longer reconciles: this is a transformation bug, not bad "
        "data. Re-run `dbt test --select <model>` and inspect the macro or model.",
    ),
    (
        r"unique_int_campaign_touches_campaign_member_id",
        "The incremental touch model holds duplicates: run "
        "`dbt build --full-refresh --select int_campaign_touches+` and investigate.",
    ),
]


def failure_hint(node_id: str) -> str:
    for pattern, hint in FAILURE_HINTS:
        if re.search(pattern, node_id):
            return hint
    if node_id.startswith("model.") or node_id.startswith("snapshot."):
        return (
            "The model failed to build: read the error above and the compiled SQL in "
            "target/run/ for this node."
        )
    return "Inspect the failing rows (run summary) and the test definition."


def dbt_failures(res: Any) -> list[dict[str, Any]]:
    """Failed/errored nodes of a dbtRunnerResult as short readable dicts."""
    failures = []
    for r in list(getattr(res.result, "results", None) or []):
        status = str(r.status).split(".")[-1].lower()
        if status in {"error", "fail"}:
            failures.append(
                {
                    "node": r.node.unique_id,
                    "name": r.node.name,
                    "resource_type": str(r.node.resource_type).split(".")[-1].lower(),
                    "status": status,
                    "message": (r.message or "").strip()[:500],
                    "file": getattr(r.node, "original_file_path", ""),
                    "hint": failure_hint(r.node.unique_id),
                    "sample": [],
                }
            )
    if not failures and res.exception is not None:
        failures.append(
            {
                "node": "dbt",
                "name": "dbt",
                "resource_type": "invocation",
                "status": "error",
                "message": str(res.exception),
                "file": "",
                "hint": "dbt could not start: check the project, profile and DUCKDB_PATH.",
                "sample": [],
            }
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


def _sample_failing_rows(db_path: Path, failures: list[dict[str, Any]], vars_: str) -> None:
    """Re-run the failed tests with --store-failures and keep 5 rows each.

    Runs before the rollback, while the bad data is still in place, so the
    run summary can show exactly which records broke the test.
    """
    tests = [f["name"] for f in failures if f["resource_type"] == "test"]
    if not tests:
        return
    res = run_dbt(
        ["test", "--select", *tests, "--store-failures", "--vars", vars_, "--quiet"], db_path
    )
    relations = {
        r.node.unique_id: getattr(r.node, "relation_name", None)
        for r in list(getattr(res.result, "results", None) or [])
    }
    con = connect(db_path)
    try:
        for f in failures:
            rel = relations.get(f["node"])
            if not rel:
                continue
            try:
                cur = con.execute(f"select * from {rel} limit 5")
                cols = [d[0] for d in cur.description]
                f["sample"] = [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
                con.execute(f"drop table if exists {rel}")  # leave no audit tables behind
            except duckdb.Error:
                continue
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Monitoring storage
# ---------------------------------------------------------------------------

_MONITORING_COLUMNS: dict[str, dict[str, str]] = {
    "pipeline_runs": {
        "run_id": "VARCHAR",
        "extract_date": "DATE",
        "label": "VARCHAR",
        "status": "VARCHAR",
        "as_of_date": "DATE",
        "loaded_at": "TIMESTAMP",
        "started_at": "TIMESTAMP",
        "finished_at": "TIMESTAMP",
        "load_seconds": "DOUBLE",
        "dbt_seconds": "DOUBLE",
        "rollback_seconds": "DOUBLE",
        "rows_loaded": "BIGINT",
        "rows_rejected": "BIGINT",
        "stale_tables_skipped": "VARCHAR",
        "ignored_columns": "VARCHAR",
        "dbt_nodes": "INTEGER",
        "dbt_failures": "INTEGER",
        "warnings": "INTEGER",
        "rolled_back": "BOOLEAN",
        "error": "VARCHAR",
        "metrics_json": "VARCHAR",
        "feed_since": "DATE",
    },
    "dbt_node_results": {
        "run_id": "VARCHAR",
        "node_id": "VARCHAR",
        "status": "VARCHAR",
        "message": "VARCHAR",
        "hint": "VARCHAR",
    },
    "check_results": {
        "run_id": "VARCHAR",
        "check_name": "VARCHAR",
        "status": "VARCHAR",
        "detail": "VARCHAR",
    },
    "reconciliation_results": {
        "checked_at": "TIMESTAMP",
        "as_of_date": "DATE",
        "relation": "VARCHAR",
        "mismatched_rows": "BIGINT",
        "seconds": "DOUBLE",
    },
    "attribution_share_history": {
        "run_id": "VARCHAR",
        "extract_date": "DATE",
        "attribution_model": "VARCHAR",
        "campaign_id": "INTEGER",
        "pipeline_share": "DOUBLE",
    },
}
# Kept for callers/tests that create the tables themselves.
_MONITORING_DDL = {
    table: ", ".join(f"{c} {t}" for c, t in cols.items())
    for table, cols in _MONITORING_COLUMNS.items()
}


def ensure_monitoring(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"create schema if not exists {MONITORING_SCHEMA}")
    for table, cols in _MONITORING_COLUMNS.items():
        con.execute(
            f"create table if not exists {MONITORING_SCHEMA}.{table} ({_MONITORING_DDL[table]})"
        )
        for col, typ in cols.items():  # forward-migrate older warehouses
            con.execute(
                f"alter table {MONITORING_SCHEMA}.{table} add column if not exists {col} {typ}"
            )


def _record(con: duckdb.DuckDBPyConnection, s: RunSummary, started: datetime) -> None:
    load = s.load
    row = {
        "run_id": s.run_id,
        "extract_date": s.extract_date,
        "label": s.label,
        "status": s.status,
        "as_of_date": s.as_of_date,
        "loaded_at": s.loaded_at,
        "started_at": started,
        "finished_at": datetime.now(),
        "load_seconds": s.timings.get("load", 0.0),
        "dbt_seconds": s.timings.get("dbt", 0.0),
        "rollback_seconds": s.timings.get("rollback", 0.0),
        "rows_loaded": sum(load.rows_loaded.values()) if load else 0,
        "rows_rejected": sum(load.rows_rejected.values()) if load else 0,
        "stale_tables_skipped": ",".join(load.stale_tables_skipped) if load else "",
        "ignored_columns": json.dumps(load.ignored_columns) if load else "{}",
        "dbt_nodes": sum(s.dbt_counts.values()),
        "dbt_failures": len(s.failures),
        "warnings": sum(c.status == "warn" for c in s.checks) + len(s.drift),
        "rolled_back": s.rolled_back,
        "error": s.error,
        "metrics_json": json.dumps(s.metrics),
        "feed_since": s.feed_since,
    }
    con.execute(f"delete from {MONITORING_SCHEMA}.pipeline_runs where run_id = ?", [s.run_id])
    con.execute(
        f"insert into {MONITORING_SCHEMA}.pipeline_runs ({', '.join(row)}) "
        f"values ({', '.join('?' * len(row))})",
        list(row.values()),
    )
    for f in s.failures:
        con.execute(
            f"insert into {MONITORING_SCHEMA}.dbt_node_results values (?, ?, ?, ?, ?)",
            [s.run_id, f["node"], f["status"], f["message"], f.get("hint", "")],
        )
    for c in s.checks:
        con.execute(
            f"insert into {MONITORING_SCHEMA}.check_results values (?, ?, ?, ?)",
            [s.run_id, c.name, c.status, c.detail],
        )


# ---------------------------------------------------------------------------
# Checkpoint / rollback
# ---------------------------------------------------------------------------


def _table_exists(con: duckdb.DuckDBPyConnection, fqtn: str) -> bool:
    schema, table = fqtn.split(".")
    return bool(
        con.execute(
            "select count(*) from information_schema.tables "
            "where table_schema = ? and table_name = ?",
            [schema, table],
        ).fetchall()[0][0]
    )


def _ckpt_name(fqtn: str) -> str:
    return f"{CHECKPOINT_SCHEMA}.{fqtn.replace('.', '__')}"


def checkpoint(con: duckdb.DuckDBPyConnection, run_id: str) -> None:
    """Copy every stateful relation; record which ones did not exist yet.

    Refuses to overwrite the checkpoint of another run: that run has not
    been committed or rolled back, and dropping its checkpoint would make
    whatever it half-applied permanent. Restore it first.
    """
    pending = pending_checkpoint(con)
    if pending is not None and pending != run_id:
        raise PipelineError(
            f"run {pending} left a checkpoint behind (it did not finish); restore it "
            "before starting another run (Pipeline does this on start)"
        )
    with _transaction(con):  # all or nothing: a half-taken checkpoint never exists
        con.execute(f"drop schema if exists {CHECKPOINT_SCHEMA} cascade")
        con.execute(f"create schema {CHECKPOINT_SCHEMA}")
        con.execute(
            f"create table {CHECKPOINT_SCHEMA}.meta "
            "(run_id varchar, relation varchar, existed boolean)"
        )
        for fqtn in STATEFUL_RELATIONS:
            existed = _table_exists(con, fqtn)
            if existed:
                con.execute(f"create table {_ckpt_name(fqtn)} as select * from {fqtn}")
            con.execute(
                f"insert into {CHECKPOINT_SCHEMA}.meta values (?, ?, ?)", [run_id, fqtn, existed]
            )


@contextlib.contextmanager
def _transaction(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    con.execute("begin transaction")
    try:
        yield
    except BaseException:
        con.execute("rollback")
        raise
    con.execute("commit")


def pending_checkpoint(con: duckdb.DuckDBPyConnection) -> str | None:
    """Run id of a checkpoint left behind by an unfinished run, if any."""
    if not _table_exists(con, f"{CHECKPOINT_SCHEMA}.meta"):
        return None
    rows = con.execute(f"select distinct run_id from {CHECKPOINT_SCHEMA}.meta").fetchall()
    return rows[0][0] if rows else None


def restore(con: duckdb.DuckDBPyConnection, run_id: str) -> None:
    """Undo run ``run_id``: restore the checkpoint and delete its feed rows.

    Verifies the checkpoint first and changes nothing if it is not intact
    (a relation missing from it, or a copy that is gone): restoring part
    of a checkpoint would mix two states. One transaction, so a process
    killed mid-restore leaves the checkpoint in place for the next start.
    """
    entries = con.execute(
        f"select relation, existed from {CHECKPOINT_SCHEMA}.meta where run_id = ?", [run_id]
    ).fetchall()
    missing = sorted(set(STATEFUL_RELATIONS) - {fqtn for fqtn, _ in entries})
    missing += [f for f, existed in entries if existed and not _table_exists(con, _ckpt_name(f))]
    if missing:
        raise PipelineError(
            f"the checkpoint of run {run_id} is incomplete ({', '.join(missing)} not saved), so "
            "it was NOT restored and nothing was changed. The warehouse may hold that run's "
            f"partial changes: inspect schema {CHECKPOINT_SCHEMA}, then rebuild the warehouse "
            "or drop the schema to accept the current state."
        )
    with _transaction(con):
        for fqtn, existed in entries:
            if _table_exists(con, fqtn):
                con.execute(f"drop table {fqtn}")
            if existed:
                con.execute(f"create schema if not exists {fqtn.split('.')[0]}")
                con.execute(f"create table {fqtn} as select * from {_ckpt_name(fqtn)}")
        for table in (FEED_TABLE, f"{RAW_SCHEMA}.{REJECTED_TABLE}"):
            if _table_exists(con, table):
                con.execute(f"delete from {table} where _load_id = ?", [run_id])
        con.execute(f"drop schema {CHECKPOINT_SCHEMA} cascade")


def feed_gaps(
    con: duckdb.DuckDBPyConnection, pending: tuple[date | None, date] | None = None
) -> list[tuple[date, date]]:
    """Holes in the member feed: (first, last) business days that no
    committed delivery covered, after the first committed delivery.

    A committed delivery covers the days (feed_since, extract_date];
    feed_since NULL means every day up to extract_date (an initial load, a
    full re-export, or a run recorded before windows were tracked).
    ``pending`` adds the window of the run in progress.
    """
    windows = con.execute(
        f"select feed_since, extract_date from {MONITORING_SCHEMA}.pipeline_runs "
        "where status in ('success', 'warning', 'loaded')"
    ).fetchall()
    if pending is not None:
        windows.append(pending)
    covered = sorted(
        (since + timedelta(days=1) if since is not None else date.min, end)
        for since, end in windows
    )
    gaps: list[tuple[date, date]] = []
    reach: date | None = None
    for first, last in covered:
        if reach is not None and first > reach + timedelta(days=1):
            gaps.append((reach + timedelta(days=1), first - timedelta(days=1)))
        reach = last if reach is None else max(reach, last)
    return gaps


def describe_gaps(gaps: list[tuple[date, date]]) -> str:
    days = ", ".join(str(a) if a == b else f"{a} to {b}" for a, b in gaps)
    return (
        f"member rows delivered on {days} never reached the warehouse (an extract was not "
        "delivered, or failed and was rolled back and not sent again). Deliver it: until then "
        "those touches are missing from every attribution model."
    )


def drop_checkpoint(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"drop schema if exists {CHECKPOINT_SCHEMA} cascade")


# ---------------------------------------------------------------------------
# Metrics and checks
# ---------------------------------------------------------------------------


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> float:
    value = con.execute(sql, params or []).fetchall()[0][0]
    return float(value or 0)


def _metrics(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    """Data-quality and volume metrics read from the built warehouse."""
    q = {
        "raw_member_rows": f"select count(*) from {FEED_TABLE}",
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
        "silent_corrections": (
            "select count(*) from marts.fct_opportunity_history where is_silent_correction"
        ),
    }
    return {k: _scalar(con, sql) for k, sql in q.items()}


def _feed_stats(con: duckdb.DuckDBPyConnection, load_id: str) -> dict[str, float]:
    """Classify the member rows of one load against everything loaded before.

    new        first version ever seen of the member
    update     newer last_modified_date, only the status changed
    correction newer last_modified_date, campaign/lead/touch date changed
    stale      older than the newest version already loaded (an old version
               re-sent, e.g. by a replayed sync cursor)
    duplicate  identical to the newest version already loaded
    """
    row = con.execute(
        f"""
        with this_load as (
            select * from {FEED_TABLE} where _load_id = ?
        ),
        prior as (
            select
                campaign_member_id,
                max(last_modified_date) as max_modified,
                arg_max(campaign_id, last_modified_date) as campaign_id,
                arg_max(lead_id, last_modified_date) as lead_id,
                arg_max(touch_date, last_modified_date) as touch_date
            from {FEED_TABLE}
            where _load_id is distinct from ?
            group by campaign_member_id
        ),
        exact as (
            select distinct p.campaign_member_id, p.member_status, p.campaign_id, p.lead_id,
                p.touch_date, p.last_modified_date
            from {FEED_TABLE} as p where p._load_id is distinct from ?
        ),
        classified as (
            select
                case
                    when p.campaign_member_id is null then 'new'
                    when t.last_modified_date < p.max_modified then 'stale'
                    when e.campaign_member_id is not null then 'duplicate'
                    when t.campaign_id is distinct from p.campaign_id
                        or t.lead_id is distinct from p.lead_id
                        or t.touch_date is distinct from p.touch_date then 'correction'
                    else 'update'
                end as kind
            from this_load as t
            left join prior as p on t.campaign_member_id = p.campaign_member_id
            left join exact as e
                on t.campaign_member_id = e.campaign_member_id
                and t.member_status is not distinct from e.member_status
                and t.campaign_id is not distinct from e.campaign_id
                and t.lead_id is not distinct from e.lead_id
                and t.touch_date is not distinct from e.touch_date
                and t.last_modified_date is not distinct from e.last_modified_date
        )
        select
            count(*) filter (where kind = 'new'),
            count(*) filter (where kind = 'update'),
            count(*) filter (where kind = 'correction'),
            count(*) filter (where kind = 'duplicate'),
            count(*) filter (where kind = 'stale')
        from classified
        """,
        [load_id, load_id, load_id],
    ).fetchall()[0]
    keys = ["feed_new", "feed_updates", "feed_corrections", "feed_duplicates", "feed_stale"]
    return {k: float(v) for k, v in zip(keys, row, strict=True)}


def _state_changes(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    """Compare full-state tables with the checkpoint taken before the load."""
    out: dict[str, float] = {}
    for table in ("raw_opportunities", "raw_campaigns"):
        fqtn, ckpt = f"{RAW_SCHEMA}.{table}", _ckpt_name(f"{RAW_SCHEMA}.{table}")
        short = table.removeprefix("raw_")
        if not _table_exists(con, ckpt):
            continue
        pk = PRIMARY_KEYS[table]
        business = (
            "stage, amount_usd, close_date, is_closed, is_won"
            if table == "raw_opportunities"
            else "campaign_name, channel, campaign_type, start_date, end_date, budget_usd"
        )
        cmp = " or ".join(f"n.{c} is distinct from o.{c}" for c in business.split(", "))
        row = con.execute(
            f"""
            select
                count(*) filter (where o.{pk} is null),
                count(*) filter (where n.{pk} is null),
                count(*) filter (where n.{pk} is not null and o.{pk} is not null and ({cmp})),
                count(*) filter (
                    where n.{pk} is not null and o.{pk} is not null and ({cmp})
                    and n.last_modified_date is not distinct from o.last_modified_date
                )
            from {fqtn} as n
            full outer join {ckpt} as o on n.{pk} = o.{pk}
            """
        ).fetchall()[0]
        out[f"{short}_new"], out[f"{short}_deleted"] = float(row[0]), float(row[1])
        out[f"{short}_changed"], out[f"{short}_silent_changes"] = float(row[2]), float(row[3])
    return out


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
        "seeds/channel_mapping.csv: add the new spelling there",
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
    if "rows_rejected" in metrics:
        add(
            "quarantined rows",
            metrics["rows_rejected"] <= REJECTED_WARN_THRESHOLD,
            f"{metrics['rows_rejected']:.0f} rows failed validation and were quarantined in "
            "raw.raw_rejected_rows (see the reasons there)",
        )
    for table in ("opportunities", "campaigns"):
        key = f"{table}_silent_changes"
        if key in metrics:
            add(
                f"silent {table} corrections",
                metrics[key] == 0,
                f"{metrics[key]:.0f} {table} changed without last_modified_date moving "
                "(a data fix or backfill upstream); the snapshot records them, but anything "
                "that syncs on last_modified_date would miss them",
            )
    if "opportunities_deleted" in metrics:
        add(
            "deleted opportunities",
            metrics["opportunities_deleted"] == 0,
            f"{metrics['opportunities_deleted']:.0f} opportunities disappeared from the "
            "full-state extract (deleted or merged in the CRM); the snapshot closes them",
        )
    if previous:
        for table in ("leads", "touches"):
            add(
                f"{table} did not shrink",
                metrics[table] >= previous.get(table, 0),
                f"{previous.get(table, 0):.0f} -> {metrics[table]:.0f} "
                "(leads and touches are never deleted; a drop means a truncated extract)",
                "fail",
            )
    return checks


def _record_shares(con: duckdb.DuckDBPyConnection, run_id: str, extract_date: date) -> None:
    con.execute(
        f"""
        insert into {MONITORING_SCHEMA}.attribution_share_history
        select ?, ?, attribution_model, campaign_id, coalesce(pipeline_share_of_model, 0)
        from marts.fct_campaign_attribution_roi
        """,
        [run_id, extract_date],
    )


def baseline_run(con: duckdb.DuckDBPyConnection, run_id: str) -> str | None:
    """The run that run ``run_id`` is compared against: the latest
    successful (success or warning) run started before it. Failed,
    rolled-back, crashed and load-only runs are never a baseline, so a bad
    delivery cannot shift the drift or volume baselines of later runs."""
    rows = con.execute(
        f"""
        select r.run_id
        from {MONITORING_SCHEMA}.pipeline_runs as r
        where r.run_id != ? and r.status in ('success', 'warning')
          and r.started_at <= coalesce(
              (select started_at from {MONITORING_SCHEMA}.pipeline_runs where run_id = ?),
              r.started_at
          )
        order by r.started_at desc
        limit 1
        """,
        [run_id, run_id],
    ).fetchall()
    return rows[0][0] if rows else None


def _drift(con: duckdb.DuckDBPyConnection, run_id: str) -> list[dict[str, Any]]:
    """Campaign share changes vs the baseline run above the drift threshold.
    A campaign absent from the baseline (created since) counts as 0."""
    base = baseline_run(con, run_id)
    if base is None:
        return []
    rows = con.execute(
        f"""
        select cur.attribution_model, cur.campaign_id,
               coalesce(prev.pipeline_share, 0) as previous_share,
               cur.pipeline_share as current_share
        from {MONITORING_SCHEMA}.attribution_share_history as cur
        left join {MONITORING_SCHEMA}.attribution_share_history as prev
          on prev.run_id = ?
         and cur.attribution_model = prev.attribution_model
         and cur.campaign_id = prev.campaign_id
        where cur.run_id = ?
          and abs(cur.pipeline_share - coalesce(prev.pipeline_share, 0)) > ?
        order by abs(cur.pipeline_share - coalesce(prev.pipeline_share, 0)) desc
        """,
        [base, run_id, DRIFT_WARN_THRESHOLD],
    ).fetchall()
    return [
        {"attribution_model": m, "campaign_id": c, "previous_share": p, "current_share": s}
        for m, c, p, s in rows
    ]


def _previous_metrics(con: duckdb.DuckDBPyConnection, run_id: str) -> dict | None:
    base = baseline_run(con, run_id)
    if base is None:
        return None
    rows = con.execute(
        f"select metrics_json from {MONITORING_SCHEMA}.pipeline_runs where run_id = ?", [base]
    ).fetchall()
    return json.loads(rows[0][0]) if rows and rows[0][0] else None


def _current_as_of(con: duckdb.DuckDBPyConnection) -> date | None:
    """The business date the warehouse is current to: the newest full-state extract."""
    return con.execute(f"select max(_extract_date) from {RAW_SCHEMA}.raw_opportunities").fetchall()[
        0
    ][0]


# ---------------------------------------------------------------------------
# Run summary
# ---------------------------------------------------------------------------


def render_summary(s: RunSummary) -> str:
    lines = [
        f"# Pipeline run {s.run_id} - {s.label} extract {s.extract_date}: {s.status.upper()}",
        "",
    ]
    if s.error:
        lines += [f"**Error:** {s.error}", ""]
    if s.rolled_back:
        lines += [
            "**Rolled back:** the warehouse was restored to its state before this delivery "
            "(checkpointed tables restored, this load's feed rows and quarantined rows "
            "deleted, models rebuilt). "
            "Fix the cause and deliver the extract again.",
            "",
        ]
    lines += ["## Load"]
    if s.load:
        lines += [f"- loaded at {s.loaded_at} (load id {s.load.load_id})"]
        lines += [f"- {t}: {n:,} rows" for t, n in s.load.rows_loaded.items()]
        if s.load.rows_rejected and sum(s.load.rows_rejected.values()):
            lines += [
                f"- quarantined: {reason} x{n} (raw.raw_rejected_rows)"
                for reason, n in s.load.reject_reasons.items()
            ]
        if s.load.ignored_columns:
            lines += [
                f"- schema change: new upstream columns ignored in {t}: {', '.join(c)}"
                for t, c in s.load.ignored_columns.items()
            ]
        if s.load.stale_tables_skipped:
            lines += [
                "- out-of-order delivery: kept the newer state of "
                + ", ".join(s.load.stale_tables_skipped)
            ]
    else:
        lines += ["- nothing loaded"]
    lines += [
        "",
        "## Execution",
        *[f"- {step}: {sec:.1f}s" for step, sec in s.timings.items()],
    ]
    if s.as_of_date:
        lines += [f"- dbt as_of_date: {s.as_of_date}"]
    if s.dbt_counts:
        lines += [f"- dbt nodes: {', '.join(f'{k}={v}' for k, v in sorted(s.dbt_counts.items()))}"]
    if s.slowest_nodes:
        lines += [
            "- slowest nodes: "
            + ", ".join(f"{n.split('.')[-1]} ({t:.2f}s)" for n, t in s.slowest_nodes)
        ]
    if s.failures:
        lines += ["", "## Failures"]
        for f in s.failures:
            lines += [
                f"- **{f['node']}** ({f['status']}, {f.get('file', '')}): {f['message']}",
            ]
            if f.get("hint"):
                lines += [f"  - what to check: {f['hint']}"]
            for row in f.get("sample", [])[:5]:
                lines += [f"  - failing row: {json.dumps(row, default=str)}"]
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


class Pipeline:
    """Processes deliveries against one warehouse file, one at a time."""

    def __init__(
        self,
        db_path: Path,
        *,
        summary_dir: Path | None = None,
        dbt_select: list[str] | None = None,
        sample_failures: bool = True,
    ) -> None:
        self.db_path = Path(db_path).resolve()
        self.summary_dir = summary_dir or REPO_ROOT / "target" / "pipeline_runs"
        self.summary_dir.mkdir(parents=True, exist_ok=True)
        self.dbt_select = dbt_select
        self.sample_failures = sample_failures
        _ensure_deps(self.db_path)
        with warehouse_lock(self.db_path):
            con = connect(self.db_path)
            try:
                create_schema(con)
                ensure_monitoring(con)
                crashed = pending_checkpoint(con)
            finally:
                con.close()
            if crashed:
                self._recover_crashed(crashed)

    # -- helpers ------------------------------------------------------------

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return connect(self.db_path)

    def _dbt_build(self, as_of: date) -> Any:
        args = [
            "build",
            "--exclude-resource-type",
            "unit_test",
            "--vars",
            json.dumps({"as_of_date": as_of.isoformat()}),
            "--quiet",
        ]
        if self.dbt_select:
            args += ["--select", *self.dbt_select]
        return run_dbt(args, self.db_path)

    def _rebuild_models(self) -> None:
        """After a restore: rebuild the derived models from the restored state.

        Incremental models and snapshots are restored from the checkpoint
        and must not be re-run here: a re-run would absorb rows that were
        committed but not yet built (a load-only delivery), and the
        rollback would no longer return the exact pre-run state. The next
        successful build processes those rows as usual.
        """
        con = self._connect()
        try:
            as_of = _current_as_of(con)
            built = _table_exists(con, "intermediate.int_campaign_touches")
        finally:
            con.close()
        if as_of is None or not built:
            # Nothing was ever loaded successfully (a failed first delivery):
            # the raw tables are empty again, so rebuild every model from
            # them. Otherwise the marts would keep the rejected delivery.
            args = ["build", "--exclude-resource-type", "test", "unit_test", "--quiet"]
        else:
            args = [
                "run",
                "--exclude",
                "config.materialized:incremental",
                "--vars",
                json.dumps({"as_of_date": as_of.isoformat()}),
                "--quiet",
            ]
        res = run_dbt(args, self.db_path)
        if not res.success:
            raise PipelineError(
                "rollback restored the raw and stateful tables but rebuilding the models "
                f"failed: {describe_failures(res)}. Run `dbt build` manually."
            )

    def _recover_crashed(self, run_id: str) -> None:
        log.warning("run %s did not finish (process died?): restoring its checkpoint", run_id)
        con = self._connect()
        try:
            restore(con, run_id)
            con.execute(
                f"update {MONITORING_SCHEMA}.pipeline_runs set status = 'failed', "
                "rolled_back = true, error = coalesce(error, 'run did not finish; recovered "
                "from checkpoint on the next start; re-deliver the ' || extract_date || "
                "' extract') where run_id = ?",
                [run_id],
            )
        finally:
            con.close()
        self._rebuild_models()

    # -- main entry ---------------------------------------------------------

    def process(self, delivery: Delivery, *, raise_on_failure: bool = True) -> RunSummary:
        """Run one delivery end to end (see the module docstring).

        Holds the warehouse lock throughout; raises WarehouseBusyError
        (recording nothing) if another process holds it.
        """
        with warehouse_lock(self.db_path):
            return self._process(delivery, raise_on_failure)

    def _process(self, delivery: Delivery, raise_on_failure: bool) -> RunSummary:
        s = RunSummary(
            run_id=uuid.uuid4().hex[:12],
            extract_date=delivery.extract_date,
            label=delivery.label,
            loaded_at=delivery.load_time(),
        )
        started = datetime.now()
        log.info("run %s: %s extract %s", s.run_id, delivery.label, delivery.extract_date)

        con = self._connect()
        try:
            pending = pending_checkpoint(con)
        finally:
            con.close()
        if pending is not None:  # an earlier run in this process died mid-way
            self._recover_crashed(pending)

        s.feed_since = delivery.feed_since
        con = self._connect()
        try:
            _record(con, s, started)  # status 'running' until it finishes
            t0 = time.perf_counter()
            checkpoint(con, s.run_id)
            s.timings["checkpoint"] = time.perf_counter() - t0
        finally:
            con.close()

        try:
            self._load(s, delivery)
            if delivery.build:
                self._build_and_check(s)
            else:
                s.status = "loaded"
        except (LoadError, KeyError, PipelineError) as err:
            s.status = "failed"
            s.error = s.error or str(err)
        except Exception as err:  # a bug or an environment problem: still roll back
            log.exception("run %s: unexpected error", s.run_id)
            s.status = "failed"
            s.error = s.error or f"unexpected {type(err).__name__}: {err}"

        t0 = time.perf_counter()
        try:
            con = self._connect()
            try:
                if s.status == "failed":
                    restore(con, s.run_id)
                    s.rolled_back = True
                elif delivery.build:
                    if s.status in ("success", "warning"):
                        _record_shares(con, s.run_id, delivery.extract_date)
                    drop_checkpoint(con)
                else:
                    drop_checkpoint(con)
            finally:
                con.close()
            if s.rolled_back:
                self._rebuild_models()
                s.timings["rollback"] = time.perf_counter() - t0
        except Exception as err:
            s.status = "failed"
            s.error = f"{s.error or ''} Rollback did not complete: {err}".strip()
            raise PipelineError(s.error) from err
        finally:
            con = self._connect()
            try:
                _record(con, s, started)
            finally:
                con.close()
            self._report(s)
        if s.status == "failed" and raise_on_failure:
            raise PipelineError(
                f"run {s.run_id} ({delivery.label} extract {delivery.extract_date}) failed and "
                f"was rolled back: {s.error}"
            )
        return s

    def _load(self, s: RunSummary, delivery: Delivery) -> None:
        t0 = time.perf_counter()
        con = self._connect()
        try:
            try:
                s.load = load_extract(
                    con,
                    delivery.data,
                    delivery.extract_date,
                    loaded_at=delivery.load_time(),
                    load_id=s.run_id,
                    **(
                        {"max_deleted_share": delivery.max_deleted_share}
                        if delivery.max_deleted_share is not None
                        else {}
                    ),
                )
            except (LoadError, KeyError) as err:
                s.failures.append(
                    {
                        "node": "load",
                        "name": "load",
                        "resource_type": "load",
                        "status": "error",
                        "message": str(err),
                        "file": "campaign_attribution/loader.py",
                        "hint": "Nothing was written (the load is one transaction). Fix the "
                        "file as described and deliver it again.",
                        "sample": [],
                    }
                )
                s.error = f"load failed: {err}"
                raise
            s.loaded_at = s.load.loaded_at  # the loader may move it forward (monotonic)
            s.metrics.update(_feed_stats(con, s.run_id))
            s.metrics.update(_state_changes(con))
            s.metrics["rows_rejected"] = float(sum(s.load.rows_rejected.values()))
            s.as_of_date = _current_as_of(con)
        finally:
            con.close()
        s.timings["load"] = time.perf_counter() - t0

    def _build_and_check(self, s: RunSummary) -> None:
        assert s.as_of_date is not None
        t0 = time.perf_counter()
        res = self._dbt_build(s.as_of_date)
        s.timings["dbt"] = time.perf_counter() - t0
        results = list(getattr(res.result, "results", None) or [])
        for r in results:
            status = str(r.status).split(".")[-1].lower()
            s.dbt_counts[status] = s.dbt_counts.get(status, 0) + 1
        s.slowest_nodes = sorted(
            ((r.node.unique_id, float(r.execution_time or 0.0)) for r in results),
            key=lambda t: -t[1],
        )[:5]
        if not res.success:
            s.failures.extend(dbt_failures(res))
            if self.sample_failures:
                vars_ = json.dumps({"as_of_date": s.as_of_date.isoformat()})
                _sample_failing_rows(self.db_path, s.failures, vars_)
            names = ", ".join(f["name"] for f in s.failures[:5])
            s.error = f"dbt build failed ({len(s.failures)} nodes: {names})"
            raise PipelineError(s.error)

        con = self._connect()
        try:
            previous = _previous_metrics(con, s.run_id)
            s.metrics.update(_metrics(con))
            s.checks = _checks(s.metrics, previous)
            gaps = feed_gaps(con, (s.feed_since, s.extract_date))
            s.checks.append(
                Check("feed_continuity", "warn", describe_gaps(gaps))
                if gaps
                else Check("feed_continuity", "pass", "no gaps in the member feed")
            )
            failed = [c for c in s.checks if c.status == "fail"]
            if failed:
                s.error = "; ".join(f"{c.name}: {c.detail}" for c in failed)
                raise PipelineError(s.error)
            _record_shares(con, s.run_id, s.extract_date)
            s.drift = _drift(con, s.run_id)
            # Shares are re-recorded by process() once the run is committed.
            con.execute(
                f"delete from {MONITORING_SCHEMA}.attribution_share_history where run_id = ?",
                [s.run_id],
            )
        finally:
            con.close()
        warned = any(c.status == "warn" for c in s.checks) or bool(s.drift)
        s.status = "warning" if warned else "success"

    def _report(self, s: RunSummary) -> None:
        (self.summary_dir / f"run_{s.extract_date.isoformat()}_{s.run_id}.md").write_text(
            render_summary(s)
        )
        for c in s.checks:
            (log.info if c.status == "pass" else log.warning)("check %s: %s", c.name, c.detail)
        if s.drift:
            log.warning(
                "%d campaign shares drifted by more than %.0f points",
                len(s.drift),
                DRIFT_WARN_THRESHOLD * 100,
            )
        if s.status == "failed":
            log.error("run %s failed and was rolled back: %s", s.run_id, s.error)

    # -- reconciliation -----------------------------------------------------

    def reconcile(self) -> dict[str, int]:
        """Full-refresh a copy of the warehouse and compare it with the
        incrementally maintained one. Returns mismatching rows per table."""
        with warehouse_lock(self.db_path):
            return self._reconcile()

    def _reconcile(self) -> dict[str, int]:
        con = self._connect()
        try:
            as_of = _current_as_of(con)
            con.execute("checkpoint")  # flush the WAL so the file copy is complete
        finally:
            con.close()
        if as_of is None:
            return {}
        started = time.perf_counter()
        compared = {
            "intermediate.int_campaign_touches": (
                "campaign_member_id, campaign_id, lead_id, member_status, touch_date, "
                "created_date, last_modified_date"
            ),
            "marts.fct_attribution_credits": (
                "attribution_model, opportunity_id, campaign_member_id, credit"
            ),
        }
        with tempfile.TemporaryDirectory(prefix="reconcile_") as tmp:
            copy = Path(tmp) / "full_refresh.duckdb"
            shutil.copyfile(self.db_path, copy)
            vars_ = json.dumps({"as_of_date": as_of.isoformat()})
            try:
                run_dbt_subprocess(
                    ["run", "--full-refresh", "--select", "int_campaign_touches+", "--vars", vars_],
                    copy,
                    Path(tmp),
                )
            except PipelineError as err:
                raise PipelineError(f"reconciliation full refresh failed: {err}") from err
            con = self._connect()
            try:
                con.execute(f"attach '{copy.as_posix()}' as fr (read_only)")
                out = {}
                for table, cols in compared.items():
                    out[table] = int(
                        _scalar(
                            con,
                            f"select count(*) from ((select {cols} from {table} except all "
                            f"select {cols} from fr.{table}) union all (select {cols} from "
                            f"fr.{table} except all select {cols} from {table}))",
                        )
                    )
                con.execute("detach fr")
                seconds = time.perf_counter() - started
                for table, n in out.items():
                    con.execute(
                        f"insert into {MONITORING_SCHEMA}.reconciliation_results "
                        "values (current_localtimestamp(), ?, ?, ?, ?)",
                        [as_of, table, n, seconds],
                    )
            finally:
                con.close()
        return out


def extract_schedule(as_of: date, extracts: int, interval_days: int) -> list[date]:
    if extracts < 1:
        raise ValueError("extracts must be >= 1")
    return [as_of - timedelta(days=interval_days * i) for i in reversed(range(extracts))]


def deliveries_for(world: World, dates: list[date], since: date | None = None) -> list[Delivery]:
    """Regular deliveries: each extract carries the member rows that became
    available since the previous one; the last one also carries the ground
    truth (defined at the simulation's as-of date)."""
    out = []
    for d in sorted(dates):
        data = render_extract(world, d, since=since)
        if d == world.config.as_of:
            data.update(simulation_tables(world))
        out.append(Delivery(d, data, feed_since=since))
        since = d
    return out


def run_pipeline(
    db_path: Path,
    world: World,
    extract_dates: list[date],
    *,
    summary_dir: Path | None = None,
    dbt_select: list[str] | None = None,
) -> list[RunSummary]:
    """Process regular deliveries for ``extract_dates``; raise on the first failure."""
    pipeline = Pipeline(db_path, summary_dir=summary_dir, dbt_select=dbt_select)
    con = pipeline._connect()
    try:
        since = con.execute(f"select max(_extract_date) from {FEED_TABLE}").fetchall()[0][0]
    finally:
        con.close()
    todo = [d for d in extract_dates if since is None or d > since]
    if len(todo) < len(extract_dates):
        early = ", ".join(str(d) for d in extract_dates if d <= since)
        raise PipelineError(
            f"extract date(s) {early} are not after the last loaded extract ({since}). "
            "Regular runs only move forward; send a late or corrected file as an explicit "
            "Delivery (see campaign_attribution.scenarios)."
        )
    return [pipeline.process(d) for d in deliveries_for(world, todo, since)]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", "warehouse.duckdb"))
    parser.add_argument("--extracts", type=int, default=14, help="Number of extracts to run.")
    parser.add_argument("--interval-days", type=int, default=1, help="Days between extracts.")
    parser.add_argument(
        "--fresh", action="store_true", help="Delete the database first (start from nothing)."
    )
    parser.add_argument(
        "--reconcile",
        action="store_true",
        help="After the runs, full-refresh a copy and compare it with the incremental state.",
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
            f"load {s.timings.get('load', 0):.1f}s  dbt {s.timings.get('dbt', 0):.1f}s"
        )
    if args.reconcile:
        mismatches = Pipeline(db_path).reconcile()
        print("Incremental vs full refresh mismatching rows:", mismatches)
        if any(mismatches.values()):
            raise SystemExit(1)
    print(f"Run summaries: {REPO_ROOT / 'target' / 'pipeline_runs'}")


if __name__ == "__main__":
    main()
