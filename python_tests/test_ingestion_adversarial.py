"""Adversarial tests of ingestion: crashes, overlapping runs, broken files.

The scenario suite (test_production_scenarios.py) drives realistic days
through the pipeline. These tests attack the recovery machinery itself:

  * a REAL process kill (SIGKILL, no cleanup code runs) at every stage of a
    delivery: while taking the checkpoint, inside the load transaction,
    after the load committed, in the middle of dbt (incremental model and
    snapshots already rewritten), after a successful build but before the
    commit, and in the middle of restoring a failed delivery. After each,
    the next start must restore the exact pre-run state, and delivering the
    file again must give exactly the warehouse an uninterrupted run gives;
  * several failures of different kinds in a row, a gap in the feed, a
    backfill and an identical re-delivery: no valid record may be lost;
  * a second process starting while a run is in flight must not mistake
    the live run's checkpoint for a crash;
  * truncated full-state files and an incomplete checkpoint are refused
    without changing anything.
"""

from __future__ import annotations

import copy
import os
import pickle
import shutil
import signal
import subprocess
import sys
import textwrap
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

from campaign_attribution.generator import simulate_world
from campaign_attribution.loader import (
    TruncatedExtractError,
    create_schema,
    load_extract,
)
from campaign_attribution.pipeline import (
    CHECKPOINT_SCHEMA,
    REPO_ROOT,
    STATEFUL_RELATIONS,
    Pipeline,
    PipelineError,
    WarehouseBusyError,
    checkpoint,
    connect,
    deliveries_for,
    ensure_monitoring,
    feed_gaps,
    pending_checkpoint,
    restore,
    warehouse_lock,
)
from campaign_attribution.profiles import GeneratorConfig
from campaign_attribution.scenarios import state_digest

# ---------------------------------------------------------------------------
# Fast: no dbt
# ---------------------------------------------------------------------------

D0 = date(2026, 10, 20)


def _rows(n: int, start: int = 1) -> list[dict]:
    return [
        {
            "lead_id": i,
            "first_name": "A",
            "last_name": "B",
            "email": f"a{i}@x.example",
            "company": "Acme Labs",
            "title": "CMO",
            "lead_source": "Website",
            "company_segment": "SMB",
            "created_date": D0,
            "lead_status": "New",
            "is_mql": False,
            "mql_date": None,
            "is_converted": False,
            "converted_date": None,
            "converted_contact_id": None,
        }
        for i in range(start, start + n)
    ]


def _member(mid: int, status: str, modified: date = D0) -> dict:
    return {
        "campaign_member_id": mid,
        "campaign_id": 1,
        "lead_id": 1,
        "member_status": status,
        "touch_date": D0,
        "created_date": D0,
        "last_modified_date": modified,
    }


@pytest.fixture
def con():
    c = duckdb.connect()
    create_schema(c)
    yield c
    c.close()


def test_truncated_full_state_extract_is_refused(con):
    load_extract(con, {"raw_leads": _rows(100)}, D0)
    with pytest.raises(TruncatedExtractError, match="50 of the 100 rows .* missing"):
        load_extract(con, {"raw_leads": _rows(50)}, D0 + timedelta(days=1))
    with pytest.raises(TruncatedExtractError, match="empty"):
        load_extract(con, {"raw_leads": []}, D0 + timedelta(days=1))
    assert con.execute("select count(*) from raw.raw_leads").fetchall()[0][0] == 100
    # Ordinary deletions (up to the limit) and growth are fine.
    load_extract(con, {"raw_leads": _rows(95, start=6)}, D0 + timedelta(days=1))
    assert con.execute("select count(*) from raw.raw_leads").fetchall()[0][0] == 95
    # A real bulk deletion goes through with an explicit override.
    load_extract(con, {"raw_leads": _rows(10)}, D0 + timedelta(days=2), max_deleted_share=1.0)
    assert con.execute("select count(*) from raw.raw_leads").fetchall()[0][0] == 10


def test_stale_empty_table_is_skipped_not_refused(con):
    """An OLDER extract never replaces the newer state, empty or not."""
    load_extract(con, {"raw_leads": _rows(5)}, D0)
    result = load_extract(con, {"raw_leads": []}, D0 - timedelta(days=3))
    assert result.stale_tables_skipped == ["raw_leads"]
    assert con.execute("select count(*) from raw.raw_leads").fetchall()[0][0] == 5


def test_feed_rows_keep_their_position_in_the_file(con):
    rows = [_member(7, "Registered"), _member(7, "Attended"), _member(8, "Sent")]
    rows.insert(1, {**_member(9, "Sent"), "touch_date": "not a date"})
    load_extract(con, {"raw_campaign_members": rows}, D0, max_reject_share=0.5)
    stored = con.execute(
        "select campaign_member_id, member_status, _load_row from raw.raw_campaign_members "
        "order by _load_row"
    ).fetchall()
    assert stored == [(7, "Registered", 0), (7, "Attended", 2), (8, "Sent", 3)]
    assert con.execute("select _load_row from raw.raw_rejected_rows").fetchall() == [(1,)]


def test_restore_refuses_an_incomplete_checkpoint(con):
    ensure_monitoring(con)
    load_extract(con, {"raw_leads": _rows(10)}, D0)
    checkpoint(con, "run1")
    con.execute("delete from raw.raw_leads where lead_id > 5")  # the run's changes
    con.execute(f"drop table {CHECKPOINT_SCHEMA}.raw__raw_leads")  # corrupt the checkpoint
    with pytest.raises(PipelineError, match="incomplete .*raw.raw_leads.* NOT restored"):
        restore(con, "run1")
    # Nothing changed: no half-restore, and the checkpoint is still there.
    assert con.execute("select count(*) from raw.raw_leads").fetchall()[0][0] == 5
    assert pending_checkpoint(con) == "run1"


def test_failed_restore_leaves_state_and_checkpoint_untouched(con, monkeypatch):
    """Restore is one transaction: an error midway undoes the part done."""
    import campaign_attribution.pipeline as pl

    ensure_monitoring(con)
    load_extract(con, {"raw_leads": _rows(10), "raw_campaign_members": [_member(1, "Sent")]}, D0)
    checkpoint(con, "run1")
    load_extract(
        con,
        {"raw_leads": _rows(10, start=2), "raw_campaign_members": [_member(2, "Sent")]},
        D0 + timedelta(days=1),
        load_id="run1",
    )
    before = con.execute("select count(*), sum(lead_id) from raw.raw_leads").fetchall()
    saved = con.execute(f"select count(*) from {CHECKPOINT_SCHEMA}.meta where existed").fetchall()
    calls = {"n": 0}
    real = pl._ckpt_name

    def flaky(fqtn: str) -> str:
        calls["n"] += 1
        # restore() names every saved copy once to verify it, then once more
        # per relation it restores: fail after two relations are restored.
        if calls["n"] == saved[0][0] + 3:
            raise RuntimeError("disk full")
        return real(fqtn)

    monkeypatch.setattr(pl, "_ckpt_name", flaky)
    with pytest.raises(RuntimeError, match="disk full"):
        restore(con, "run1")
    assert con.execute("select count(*), sum(lead_id) from raw.raw_leads").fetchall() == before
    assert con.execute("select count(*) from raw.raw_campaign_members").fetchall()[0][0] == 2
    assert pending_checkpoint(con) == "run1"
    monkeypatch.setattr(pl, "_ckpt_name", real)
    restore(con, "run1")  # the retry completes
    assert con.execute("select sum(lead_id) from raw.raw_leads").fetchall()[0][0] == 55
    assert con.execute("select count(*) from raw.raw_campaign_members").fetchall()[0][0] == 1


def test_feed_gaps_are_found_and_closed(con):
    ensure_monitoring(con)

    def run(run_id: str, since: date | None, extract: date, status: str = "success") -> None:
        con.execute(
            "insert into monitoring.pipeline_runs (run_id, extract_date, feed_since, status) "
            "values (?, ?, ?, ?)",
            [run_id, extract, since, status],
        )

    d = [D0 + timedelta(days=i) for i in range(8)]
    run("a", None, d[0])  # initial load: everything up to d0
    run("b", d[0], d[1])
    assert feed_gaps(con) == []
    run("c", d[1], d[2], status="failed")  # rolled back: covers nothing
    run("d", d[2], d[3])
    run("e", d[4], d[5], status="loaded")
    assert feed_gaps(con) == [(d[2], d[2]), (d[4], d[4])]
    assert feed_gaps(con, pending=(d[1], d[2])) == [(d[4], d[4])]  # the retry in progress
    run("f", d[1], d[2])  # the retry commits
    run("g", d[3], d[4])  # the late file arrives
    assert feed_gaps(con) == []


def test_a_held_lock_excludes_a_second_process(tmp_path):
    db = tmp_path / "w.duckdb"
    ready = tmp_path / "locked"
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time, pathlib\n"
            "from campaign_attribution.pipeline import warehouse_lock\n"
            "with warehouse_lock(pathlib.Path(sys.argv[1])):\n"
            "    pathlib.Path(sys.argv[2]).touch()\n"
            "    time.sleep(120)\n",
            str(db),
            str(ready),
        ],
        cwd=REPO_ROOT,
    )
    try:
        _wait_for(ready, holder)
        with (
            pytest.raises(WarehouseBusyError, match="another pipeline process"),
            warehouse_lock(db),
        ):
            pass
    finally:
        holder.kill()
        holder.wait()
    with warehouse_lock(db):  # the OS released the dead holder's lock
        pass


def test_pipeline_connect_waits_for_a_brief_reader_and_gives_up_on_a_long_one(tmp_path):
    """A dashboard query holds the file for a moment; the pipeline waits for it.
    A reader that keeps it open makes the run fail before it changes anything."""
    db = tmp_path / "w.duckdb"
    duckdb.connect(str(db)).close()
    ready = tmp_path / "reading"

    def reader(seconds: float) -> subprocess.Popen:
        ready.unlink(missing_ok=True)
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys, time, pathlib, duckdb\n"
                "con = duckdb.connect(sys.argv[1], read_only=True)\n"
                "pathlib.Path(sys.argv[2]).touch()\n"
                "time.sleep(float(sys.argv[3]))\n",
                str(db),
                str(ready),
                str(seconds),
            ]
        )
        _wait_for(ready, proc)
        return proc

    brief = reader(1.0)
    try:
        connect(db, wait_s=30).close()
    finally:
        brief.wait()
    long = reader(60.0)
    try:
        with pytest.raises(duckdb.IOException, match="lock"):
            connect(db, wait_s=0.5)
    finally:
        long.kill()
        long.wait()


def _wait_for(path: Path, proc: subprocess.Popen, timeout: float = 180) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if proc.poll() is not None:
            raise AssertionError(f"child exited early with {proc.returncode}")
        if time.monotonic() > deadline:
            raise AssertionError("child did not get ready in time")
        time.sleep(0.2)


# ---------------------------------------------------------------------------
# Integration: real dbt builds, real process kills
# ---------------------------------------------------------------------------

# Runs in a child process: processes one pickled delivery and SIGKILLs
# itself at the requested stage (no finally blocks or atexit handlers run,
# exactly like the OOM killer or a power cut).
CHILD = textwrap.dedent(
    """
    import os, pickle, signal, sys, pathlib
    import campaign_attribution.loader as loader
    import campaign_attribution.pipeline as pl

    db, stage, delivery_file, ready = sys.argv[1:5]
    delivery = pickle.loads(pathlib.Path(delivery_file).read_bytes())

    def die():
        os.kill(os.getpid(), signal.SIGKILL)

    def after(n, func, before=None):
        calls = {"n": 0}
        def wrapper(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == n:
                if before:
                    before(*args, **kwargs)
                die()
            return func(*args, **kwargs)
        return wrapper

    if stage == "checkpoint":  # inside the checkpoint transaction
        pl._ckpt_name = after(3, pl._ckpt_name)
    elif stage == "load":  # inside the load transaction, one table written
        loader._insert_valid = after(2, loader._insert_valid)
    elif stage == "after_load":  # load committed, dbt not started
        pl._feed_stats = after(1, pl._feed_stats)
    elif stage == "dbt":  # incremental model and snapshots rewritten, marts not
        real_dbt = pl.run_dbt
        def partial(args, db_path):
            real_dbt([*args, "--select", "staging", "int_campaign_touches",
                      "resource_type:snapshot"], db_path)
            die()
        pl.run_dbt = partial
    elif stage == "before_commit":  # build and checks passed, not committed
        pl._record_shares = after(1, pl._record_shares)
    elif stage == "restore":  # a failed delivery, killed while rolling back
        real_restore, real_name = pl.restore, pl._ckpt_name
        state = {"restoring": False, "n": 0}
        def name(fqtn):
            if state["restoring"]:
                state["n"] += 1
                if state["n"] == len(pl.STATEFUL_RELATIONS) + 3:
                    die()
            return real_name(fqtn)
        def restore(con, run_id):
            state["restoring"] = True
            return real_restore(con, run_id)
        pl._ckpt_name, pl.restore = name, restore
    elif stage == "hold":  # a long run: signal the parent, then wait in dbt
        import time
        def slow(args, db_path):
            pathlib.Path(ready).touch()
            time.sleep(300)
        pl.run_dbt = slow
    pl.Pipeline(pathlib.Path(db), summary_dir=pathlib.Path(db).parent / "runs").process(
        delivery, raise_on_failure=False
    )
    sys.exit(3)  # the kill did not happen
    """
)


def _child(db: Path, stage: str, delivery, work: Path) -> subprocess.Popen:
    script, payload = work / "child.py", work / f"{stage}.pickle"
    script.write_text(CHILD)
    payload.write_bytes(pickle.dumps(delivery))
    return subprocess.Popen(
        [sys.executable, str(script), str(db), stage, str(payload), str(work / "ready")],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )


def _content_digest(db: Path) -> dict[str, tuple]:
    """Business content of the stateful relations and the main marts,
    without run ids (a retry gets a new run id, nothing else may differ)."""
    out = {}
    con = duckdb.connect(str(db))
    try:
        for rel in (
            *STATEFUL_RELATIONS,
            "raw.raw_campaign_members",
            "marts.fct_attribution_credits",
        ):
            schema, table = rel.split(".")
            cols = [
                c
                for (c,) in con.execute(
                    "select column_name from information_schema.columns "
                    "where table_schema = ? and table_name = ? order by ordinal_position",
                    [schema, table],
                ).fetchall()
                if c != "_load_id"
            ]
            if not cols:
                out[rel] = None
                continue
            out[rel] = con.execute(
                f"select count(*), md5(coalesce(string_agg(r, '|' order by r), '')) from "
                f"(select cast(row({', '.join(cols)}) as varchar) as r from {rel})"
            ).fetchall()[0]
    finally:
        con.close()
    return out


def _flush(db: Path) -> None:
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    try:
        con.execute("checkpoint")
    finally:
        con.close()


@pytest.fixture(scope="module")
def history(tmp_path_factory):
    """A warehouse after day 0, and the reference result of day 1 on it."""
    world = simulate_world(GeneratorConfig(n_leads=1500, n_campaigns=10))
    as_of = world.config.as_of
    days = deliveries_for(world, [as_of - timedelta(days=2), as_of - timedelta(days=1), as_of])
    root = tmp_path_factory.mktemp("adversarial")
    base = root / "base.duckdb"
    Pipeline(base, summary_dir=root / "runs").process(days[0])
    _flush(base)
    reference = root / "reference.duckdb"
    shutil.copyfile(base, reference)
    Pipeline(reference, summary_dir=root / "runs").process(days[1])
    _flush(reference)
    return {
        "days": days,
        "base": base,
        "base_state": state_digest(base),
        "reference": _content_digest(reference),
        "root": root,
    }


def _orphan(delivery):
    bad = copy.deepcopy(delivery)
    template = dict(bad.data["raw_campaign_members"][0])
    bad.data["raw_campaign_members"].append(
        {**template, "campaign_member_id": 30_000_000, "campaign_id": 9999}
    )
    return bad


@pytest.mark.integration
@pytest.mark.parametrize(
    "stage", ["checkpoint", "load", "after_load", "dbt", "before_commit", "restore"]
)
def test_process_killed_at_any_stage_recovers_exactly(history, stage, tmp_path):
    db = tmp_path / "w.duckdb"
    shutil.copyfile(history["base"], db)
    day1 = history["days"][1]
    proc = _child(db, stage, _orphan(day1) if stage == "restore" else day1, tmp_path)
    _, err = proc.communicate(timeout=600)
    assert proc.returncode == -signal.SIGKILL, err.decode()[-2000:]

    Pipeline(db, summary_dir=tmp_path / "runs")  # the next start recovers
    assert state_digest(db) == history["base_state"], f"not restored after a kill at {stage}"
    con = duckdb.connect(str(db))
    try:
        status = con.execute(
            "select status, rolled_back, error from monitoring.pipeline_runs "
            "order by started_at desc limit 1"
        ).fetchall()[0]
        assert (
            con.execute(
                "select count(*) from information_schema.schemata where schema_name = ?",
                [CHECKPOINT_SCHEMA],
            ).fetchall()[0][0]
            == 0
        )
    finally:
        con.close()
    if stage != "checkpoint":  # the run row is written before the checkpoint
        assert status[:2] == ("failed", True)
        assert "re-deliver the" in status[2] or stage == "restore"

    s = Pipeline(db, summary_dir=tmp_path / "runs").process(day1)
    assert s.status in {"success", "warning"}
    assert _content_digest(db) == history["reference"], f"retry after a kill at {stage} differs"


@pytest.mark.integration
def test_overlapping_run_does_not_touch_the_live_checkpoint(history, tmp_path):
    """A second process must not take a running job's checkpoint for a crash."""
    db = tmp_path / "w.duckdb"
    shutil.copyfile(history["base"], db)
    holder = _child(db, "hold", history["days"][1], tmp_path)
    try:
        _wait_for(tmp_path / "ready", holder)  # loaded, checkpoint pending, in "dbt"
        with pytest.raises(WarehouseBusyError):
            Pipeline(db, summary_dir=tmp_path / "runs")
    finally:
        holder.kill()
        holder.wait()
    # The live run was not disturbed: its checkpoint and its rows are intact.
    con = duckdb.connect(str(db), read_only=True)
    try:
        assert pending_checkpoint(con) is not None
        running = con.execute(
            "select count(*) from monitoring.pipeline_runs where status = 'running'"
        ).fetchall()[0][0]
    finally:
        con.close()
    assert running == 1
    Pipeline(db, summary_dir=tmp_path / "runs")  # holder is dead now: recovery
    assert state_digest(db) == history["base_state"]


@pytest.mark.integration
def test_repeated_failures_gap_backfill_and_redelivery_lose_nothing(history, tmp_path):
    """Three different failures of day 1, day 2 processed over the gap, day 1
    backfilled, day 2 delivered twice: the result must hold every record a
    clean day-1, day-2 history holds."""
    db = tmp_path / "w.duckdb"
    shutil.copyfile(history["base"], db)
    _, day1, day2 = history["days"]
    pipeline = Pipeline(db, summary_dir=tmp_path / "runs")

    renamed = copy.deepcopy(day1)
    for row in renamed.data["raw_opportunities"]:
        row["amount"] = row.pop("amount_usd")
    truncated = copy.deepcopy(day1)
    truncated.data["raw_leads"] = truncated.data["raw_leads"][: len(day1.data["raw_leads"]) // 2]
    for bad, why in [(renamed, "missing required columns"), (truncated, "truncated"),
                     (_orphan(day1), "dbt build failed")]:  # fmt: skip
        s = pipeline.process(bad, raise_on_failure=False)
        assert s.status == "failed" and s.rolled_back and why in s.error, s.error
        assert state_digest(db) == history["base_state"]

    s = pipeline.process(day2)  # day 1 is still missing
    gap = {c.name: c for c in s.checks}["feed_continuity"]
    assert s.status == "warning" and gap.status == "warn"
    assert str(day1.extract_date) in gap.detail

    s = pipeline.process(day1)  # the backfill closes the gap
    assert {c.name: c.status for c in s.checks}["feed_continuity"] == "pass"
    assert "raw_leads" in s.load.stale_tables_skipped  # day 2's state is newer

    clean = tmp_path / "clean.duckdb"
    shutil.copyfile(history["base"], clean)
    clean_pipeline = Pipeline(clean, summary_dir=tmp_path / "runs")
    clean_pipeline.process(day1)
    clean_pipeline.process(day2)
    _flush(db)
    _flush(clean)

    def business(path: Path) -> dict:
        con = duckdb.connect(str(path))
        try:
            return {
                "touches": con.execute(
                    "select campaign_member_id, campaign_id, lead_id, member_status, touch_date, "
                    "last_modified_date from intermediate.int_campaign_touches order by 1"
                ).fetchall(),
                "credits": con.execute(
                    "select attribution_model, opportunity_id, campaign_member_id, "
                    "round(credit, 9) from marts.fct_attribution_credits order by 1, 2, 3"
                ).fetchall(),
                "leads": con.execute(
                    "select * exclude (_extract_date, _loaded_at, _load_id, _load_row) "
                    "from raw.raw_leads order by lead_id"
                ).fetchall(),
            }
        finally:
            con.close()

    expected = business(clean)
    assert business(db) == expected

    s = pipeline.process(day2)  # the identical file again changes nothing
    assert s.status in {"success", "warning"}
    _flush(db)
    assert business(db) == expected
