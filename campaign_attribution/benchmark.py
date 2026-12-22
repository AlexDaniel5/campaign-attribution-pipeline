"""Reproducible pipeline benchmarks at increasing data volumes.

    python -m campaign_attribution.benchmark --sizes 1000 10000 100000 --out docs/benchmarks

A size is the number of OPPORTUNITIES the simulated world should produce.
Leads, campaign members and contacts follow from the simulation, and
campaigns are scaled in proportion too (30 campaigns per 743
opportunities, the default world). Opportunities per lead fall slightly as
the campaign calendar grows (each lead's journey samples from more,
shorter-lived campaigns), so the lead count is calibrated on measured
worlds (~30 leads per opportunity at these scales) rather than on the
default world's 27. The size reached is reported; it lands within a few
percent of the target. The 100k world has ~3M leads and ~4,000 campaigns.

Each stage runs in its own process so its peak memory (max RSS, from
wait4) is measured separately:

  generate+load  simulate the world, render the extract of the day before
                 the snapshot date (full history) and load it
  dbt full       ``dbt build`` (models, snapshots, seeds and data tests;
                 unit tests excluded) on the full history: the first run
  daily          one production delivery through Pipeline.process: the
                 snapshot date's extract (one day of member rows, full-state
                 tables), with checkpoint, load, incremental dbt build,
                 checks and monitoring
  full refresh   ``dbt build --full-refresh`` on the same data as daily,
                 the alternative to incremental processing

Per-model timings come from dbt's run_results.json; storage from the
DuckDB file and duckdb_tables(). Results are written as JSON and a
Markdown table. Generation is deterministic (fixed seed), so a rerun
measures the same data; timings vary with the machine.
"""

from __future__ import annotations

import argparse
import json
import os
import pickle
import platform
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
# Calibrated: 26,918 leads gave 886 opportunities and 268,442 gave 9,056
# (seed 42, proportional campaigns), i.e. ~29.9 leads per opportunity.
LEADS_PER_OPPORTUNITY = 29.9
CAMPAIGNS_PER_OPPORTUNITY = 30 / 743


def world_size(opportunities: int, campaigns: str = "proportional") -> tuple[int, int]:
    leads = round(opportunities * LEADS_PER_OPPORTUNITY)
    n_campaigns = (
        max(8, round(opportunities * CAMPAIGNS_PER_OPPORTUNITY))
        if campaigns == "proportional"
        else int(campaigns)
    )
    return leads, n_campaigns


# ---------------------------------------------------------------------------
# Stages (each runs in a child process)
# ---------------------------------------------------------------------------


def _stage_generate_load(db: Path, work: Path, leads: int, campaigns: int, seed: int) -> dict:
    import duckdb

    from campaign_attribution.extract import render_extract
    from campaign_attribution.generator import simulate_world
    from campaign_attribution.loader import create_schema, load_extract
    from campaign_attribution.profiles import GeneratorConfig

    out: dict[str, Any] = {}
    t0 = time.perf_counter()
    world = simulate_world(GeneratorConfig(seed=seed, n_leads=leads, n_campaigns=campaigns))
    out["generate_s"] = time.perf_counter() - t0

    as_of = world.config.as_of
    t0 = time.perf_counter()
    history = render_extract(world, as_of - timedelta(days=1))
    delta = render_extract(world, as_of, since=as_of - timedelta(days=1))
    delta["sim_campaign_ground_truth"] = world.ground_truth
    out["render_s"] = time.perf_counter() - t0
    out["rows"] = {t: len(r) for t, r in history.items()}
    out["delta_rows"] = {t: len(r) for t, r in delta.items()}
    out["opportunities"] = len(history["raw_opportunities"])
    with (work / "delta.pkl").open("wb") as fh:
        pickle.dump((as_of, delta), fh)
    del world

    t0 = time.perf_counter()
    con = duckdb.connect(str(db))
    create_schema(con, replace=True)
    # Simulated clock, consistent with the daily delivery's (as_of + 1 day,
    # 06:00): the history arrives the morning after its extract date.
    load_extract(
        con,
        history,
        as_of - timedelta(days=1),
        load_id="history",
        loaded_at=datetime.combine(as_of, dtime(6)),
    )
    con.close()
    out["load_s"] = time.perf_counter() - t0
    return out


def _dbt_cli(args: list[str], db: Path, work: Path) -> dict:
    target = work / "target"
    t0 = time.perf_counter()
    proc = subprocess.run(
        [
            sys.executable, "-m", "dbt.cli.main", *args, "--quiet",
            "--project-dir", str(REPO_ROOT), "--profiles-dir", str(REPO_ROOT),
            "--target-path", str(target), "--log-path", str(work / "logs"),
        ],
        cwd=REPO_ROOT,
        env={**os.environ, "DUCKDB_PATH": str(db)},
        capture_output=True,
        text=True,
        check=False,
    )  # fmt: skip
    elapsed = time.perf_counter() - t0
    if proc.returncode != 0:
        raise RuntimeError(f"dbt {' '.join(args)} failed:\n{(proc.stdout + proc.stderr)[-3000:]}")
    results = json.loads((target / "run_results.json").read_text())["results"]
    nodes = {r["unique_id"]: r["execution_time"] for r in results}
    return {"seconds": elapsed, "nodes": nodes}


def _stage_dbt(db: Path, work: Path, as_of: str, full_refresh: bool) -> dict:
    args = [
        "build",
        "--exclude-resource-type",
        "unit_test",
        "--vars",
        json.dumps({"as_of_date": as_of}),
    ]
    if full_refresh:
        args.append("--full-refresh")
    return _dbt_cli(args, db, work)


def _stage_daily(db: Path, work: Path) -> dict:
    import duckdb

    from campaign_attribution.pipeline import Delivery, Pipeline

    with (work / "delta.pkl").open("rb") as fh:
        as_of, delta = pickle.load(fh)
    t0 = time.perf_counter()
    pipeline = Pipeline(db, summary_dir=work / "runs", sample_failures=False)
    s = pipeline.process(Delivery(as_of, delta, label="benchmark daily"))
    seconds = time.perf_counter() - t0
    # The run must have done real incremental work: every member row of the
    # delivery has to reach int_campaign_touches (as a new or updated touch).
    con = duckdb.connect(str(db))  # same config as the in-process dbt connection
    try:
        reached = con.execute(
            "select count(*) from intermediate.int_campaign_touches where _load_id = ?",
            [s.run_id],
        ).fetchall()[0][0]
    finally:
        con.close()
    expected = len({r["campaign_member_id"] for r in delta["raw_campaign_members"]})
    if reached != expected:
        raise RuntimeError(
            f"only {reached} of {expected} delivered members reached int_campaign_touches"
        )
    return {
        "seconds": seconds,
        "touches_from_delivery": reached,
        "delivered_member_rows": len(delta["raw_campaign_members"]),
        "status": s.status,
        "timings": s.timings,
        "slowest_nodes": s.slowest_nodes,
    }


def _storage(db: Path) -> dict:
    import duckdb

    con = duckdb.connect(str(db), read_only=True)
    try:
        by_schema = dict(
            con.execute(
                "select schema_name, sum(estimated_size) from duckdb_tables() group by 1"
            ).fetchall()
        )
    finally:
        con.close()
    return {"file_mb": db.stat().st_size / 1e6, "rows_by_schema": by_schema}


STAGES = {
    "generate_load": lambda a: _stage_generate_load(
        Path(a.db), Path(a.work), a.leads, a.campaigns, a.seed
    ),
    "dbt_full": lambda a: _stage_dbt(Path(a.db), Path(a.work), a.as_of, full_refresh=False),
    "daily": lambda a: _stage_daily(Path(a.db), Path(a.work)),
    "full_refresh": lambda a: _stage_dbt(Path(a.db), Path(a.work), a.as_of, full_refresh=True),
    "storage": lambda a: _storage(Path(a.db)),
}


def _run_stage(stage: str, **kw: Any) -> dict:
    """Run one stage in a child process; add wall time and peak RSS."""
    out_file = Path(kw["work"]) / f"{stage}.json"
    cmd = [sys.executable, "-m", "campaign_attribution.benchmark", "--stage", stage]
    for k, v in kw.items():
        cmd += [f"--{k.replace('_', '-')}", str(v)]
    t0 = time.perf_counter()
    proc = subprocess.Popen(cmd, cwd=REPO_ROOT)
    _, status, usage = os.wait4(proc.pid, 0)
    wall = time.perf_counter() - t0
    if os.waitstatus_to_exitcode(status) != 0:
        raise RuntimeError(f"benchmark stage {stage} failed (exit {status})")
    result = json.loads(out_file.read_text())
    # ru_maxrss: the largest resident set of the child and of the processes
    # it waited for (the dbt subprocess of the dbt stages). KiB on Linux,
    # bytes on macOS.
    scale = 1 if sys.platform == "darwin" else 1024
    result["wall_s"] = wall
    result["peak_rss_mb"] = usage.ru_maxrss * scale / 1e6
    return result


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------


def benchmark_size(opportunities: int, *, campaigns: str, seed: int, keep: Path | None) -> dict:
    leads, n_campaigns = world_size(opportunities, campaigns)
    with tempfile.TemporaryDirectory(prefix=f"bench_{opportunities}_") as tmp:
        work = keep / f"opps_{opportunities}" if keep else Path(tmp)
        work.mkdir(parents=True, exist_ok=True)
        db = work / "warehouse.duckdb"
        for p in (db, db.with_suffix(".duckdb.wal")):
            p.unlink(missing_ok=True)
        common = {"db": db, "work": work}
        print(
            f"[{opportunities:,} opportunities] {leads:,} leads, {n_campaigns} campaigns",
            flush=True,
        )
        res: dict[str, Any] = {
            "target_opportunities": opportunities,
            "leads": leads,
            "campaigns": n_campaigns,
        }
        res["generate_load"] = _run_stage(
            "generate_load", **common, leads=leads, campaigns=n_campaigns, seed=seed
        )
        print(f"  generate+load {res['generate_load']['wall_s']:.1f}s", flush=True)
        with (work / "delta.pkl").open("rb") as fh:
            as_of, _ = pickle.load(fh)
        history_as_of = (as_of - timedelta(days=1)).isoformat()
        res["dbt_full"] = _run_stage("dbt_full", **common, as_of=history_as_of)
        print(f"  dbt full build {res['dbt_full']['seconds']:.1f}s", flush=True)
        res["storage_after_full"] = _run_stage("storage", **common)
        res["daily"] = _run_stage("daily", **common)
        print(f"  daily run {res['daily']['seconds']:.1f}s", flush=True)
        res["full_refresh"] = _run_stage("full_refresh", **common, as_of=as_of.isoformat())
        print(f"  full refresh {res['full_refresh']['seconds']:.1f}s", flush=True)
        res["storage"] = _run_stage("storage", **common)
    return res


def _node_name(unique_id: str) -> str:
    """model.project.name -> name; test.project.name.0a1b2c3d4e -> name (test)"""
    parts = unique_id.split(".")
    if parts[0] == "test" and len(parts) >= 4:
        return f"{parts[2]} (test)"
    return parts[-1]


def _slowest(nodes: dict[str, float], k: int = 6) -> list[tuple[str, float]]:
    return sorted(((_node_name(n), t) for n, t in nodes.items()), key=lambda x: -x[1])[:k]


def render_markdown(results: list[dict], meta: dict) -> str:
    lines = [
        "# Benchmark results",
        "",
        f"Machine: {meta['machine']}. Python {meta['python']}, DuckDB {meta['duckdb']}, "
        f"dbt threads {meta['threads']}. Seed {meta['seed']}. Generated by "
        "`python -m campaign_attribution.benchmark`.",
        "",
        "| opportunities | leads | campaigns | member rows | generate | load | "
        "dbt full build | daily run (incremental) | dbt full refresh | peak RSS gen+load | "
        "peak RSS dbt | warehouse |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        g = r["generate_load"]
        rows = g["rows"]
        lines.append(
            f"| {g['opportunities']:,} | {r['leads']:,} | {r['campaigns']:,} | "
            f"{rows['raw_campaign_members']:,} | {g['generate_s']:.1f}s | {g['load_s']:.1f}s | "
            f"{r['dbt_full']['seconds']:.1f}s | {r['daily']['seconds']:.1f}s | "
            f"{r['full_refresh']['seconds']:.1f}s | {g['peak_rss_mb']:,.0f} MB | "
            f"{max(r['dbt_full']['peak_rss_mb'], r['full_refresh']['peak_rss_mb']):,.0f} MB | "
            f"{r['storage']['file_mb']:,.0f} MB |"
        )
    lines += ["", "## Daily run breakdown", ""]
    lines += [
        "| opportunities | member rows delivered | reached touches | checkpoint | load "
        "| dbt build | slowest nodes in the daily run |"
    ]
    lines += ["|---:|---:|---:|---:|---:|---:|---|"]
    for r in results:
        d = r["daily"]
        t = d["timings"]
        slow = ", ".join(f"{_node_name(n)} {s:.1f}s" for n, s in d["slowest_nodes"][:4])
        lines.append(
            f"| {r['generate_load']['opportunities']:,} | {d.get('delivered_member_rows', 0):,} "
            f"| {d.get('touches_from_delivery', 0):,} | {t.get('checkpoint', 0):.1f}s | "
            f"{t.get('load', 0):.1f}s | {t.get('dbt', 0):.1f}s | {slow} |"
        )
    lines += ["", "## Slowest nodes, full build", ""]
    for r in results:
        slow = ", ".join(f"{n} {s:.1f}s" for n, s in _slowest(r["dbt_full"]["nodes"]))
        lines.append(f"- {r['generate_load']['opportunities']:,} opportunities: {slow}")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sizes", type=int, nargs="+", default=[1000, 10000])
    parser.add_argument(
        "--campaigns",
        default="proportional",
        help="'proportional' (default) or a fixed campaign count for every size.",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "target" / "benchmarks")
    parser.add_argument("--keep", type=Path, help="Keep each size's warehouse under this dir.")
    # internal: run one stage
    parser.add_argument("--stage", choices=sorted(STAGES), help=argparse.SUPPRESS)
    for name in ("db", "work", "as-of"):
        parser.add_argument(f"--{name}", help=argparse.SUPPRESS)
    parser.add_argument("--leads", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.stage:
        if args.stage == "generate_load":
            args.campaigns = int(args.campaigns)
        result = STAGES[args.stage](args)
        Path(args.work, f"{args.stage}.json").write_text(json.dumps(result, default=str))
        return

    import duckdb
    import yaml

    profile = yaml.safe_load((REPO_ROOT / "profiles.yml").read_text())
    meta = {
        "machine": f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPUs",
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "threads": profile["campaign_attribution"]["outputs"]["dev"].get("threads"),
        "seed": args.seed,
    }
    results = [
        benchmark_size(n, campaigns=args.campaigns, seed=args.seed, keep=args.keep)
        for n in args.sizes
    ]
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "results.json").write_text(json.dumps({"meta": meta, "results": results}, indent=2))
    (args.out / "RESULTS.md").write_text(render_markdown(results, meta))
    print(render_markdown(results, meta))


if __name__ == "__main__":
    main()
