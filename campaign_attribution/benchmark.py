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

  generate       simulate the world and stream two extracts straight to
                 landing files (extract.stream_extract): the day before the
                 snapshot date (full history) and the snapshot date's
                 delivery. Generation and rendering are one pass.
  load           load the history extract (DuckDB validation with
                 TRY_CAST, quarantine, insert: one transaction)
  dbt full       ``dbt build`` (models, snapshots, seeds and data tests;
                 unit tests excluded) on the full history: the first run
  daily          one production delivery through Pipeline.process: the
                 snapshot date's extract (one day of member rows, full-state
                 tables), with checkpoint, load, incremental dbt build,
                 checks and monitoring
  full refresh   ``dbt build --full-refresh`` on the same data as daily,
                 the alternative to incremental processing
  report         the static HTML attribution report from the marts

With ``--repeats N`` every size is benchmarked N times from scratch; the
tables show the median and the range of each timing, and the run fails if
the repeats did not produce identical data (row counts, opportunities,
touches reached): the benchmark checks its own reproducibility.

Per-model timings come from dbt's run_results.json; storage from the
DuckDB file and duckdb_tables(). Results are written as JSON and Markdown
tables. Generation is deterministic (fixed seed), so a rerun measures the
same data; timings vary with the machine and its load (recorded).
"""

from __future__ import annotations

import argparse
import json
import os
import pickle
import platform
import statistics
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


def _stage_generate(work: Path, leads: int, campaigns: int, seed: int) -> dict:
    from campaign_attribution.extract import stream_extract
    from campaign_attribution.loader import LandedFile
    from campaign_attribution.profiles import GeneratorConfig

    cfg = GeneratorConfig(seed=seed, n_leads=leads, n_campaigns=campaigns)
    as_of = cfg.as_of
    day_before = as_of - timedelta(days=1)
    t0 = time.perf_counter()
    (history, delta), _ = stream_extract(
        cfg, [(day_before, None), (as_of, day_before)], work / "landing"
    )
    seconds = time.perf_counter() - t0

    def rows(data: dict) -> dict[str, int]:
        return {t: v.rows if isinstance(v, LandedFile) else len(v) for t, v in data.items()}

    with (work / "extracts.pkl").open("wb") as fh:
        pickle.dump((as_of, history, delta), fh)
    return {
        "generate_s": seconds,
        "rows": rows(history),
        "delta_rows": rows(delta),
        "opportunities": rows(history)["raw_opportunities"],
    }


def _stage_load(db: Path, work: Path) -> dict:
    import duckdb

    from campaign_attribution.loader import create_schema, load_extract

    with (work / "extracts.pkl").open("rb") as fh:
        as_of, history, _ = pickle.load(fh)
    t0 = time.perf_counter()
    con = duckdb.connect(str(db))
    create_schema(con, replace=True)
    # Simulated clock, consistent with the daily delivery's (as_of + 1 day,
    # 06:00): the history arrives the morning after its extract date.
    result = load_extract(
        con,
        history,
        as_of - timedelta(days=1),
        load_id="history",
        loaded_at=datetime.combine(as_of, dtime(6)),
    )
    con.close()
    return {
        "load_s": time.perf_counter() - t0,
        "rows_loaded": sum(result.rows_loaded.values()),
        "rows_rejected": sum(result.rows_rejected.values()),
    }


def _stage_report(db: Path, work: Path) -> dict:
    from campaign_attribution.report import build_report

    t0 = time.perf_counter()
    out = build_report(db, work / "report.html")
    return {"seconds": time.perf_counter() - t0, "bytes": out.stat().st_size}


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

    with (work / "extracts.pkl").open("rb") as fh:
        as_of, _, delta = pickle.load(fh)
    members = delta["raw_campaign_members"]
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
        # Landing format: row position, then the columns (campaign_member_id first).
        expected = con.execute(
            "select count(distinct column1) from read_csv(?, header = false, all_varchar = true)",
            [str(members.path)],
        ).fetchall()[0][0]
    finally:
        con.close()
    if reached != expected:
        raise RuntimeError(
            f"only {reached} of {expected} delivered members reached int_campaign_touches"
        )
    return {
        "seconds": seconds,
        "touches_from_delivery": reached,
        "delivered_member_rows": members.rows,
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
    "generate": lambda a: _stage_generate(Path(a.work), a.leads, a.campaigns, a.seed),
    "load": lambda a: _stage_load(Path(a.db), Path(a.work)),
    "report": lambda a: _stage_report(Path(a.db), Path(a.work)),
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
            "load_average": os.getloadavg()[0] if hasattr(os, "getloadavg") else None,
        }
        res["generate"] = _run_stage(
            "generate", work=work, leads=leads, campaigns=n_campaigns, seed=seed
        )
        res["load"] = _run_stage("load", **common)
        with (work / "extracts.pkl").open("rb") as fh:
            as_of = pickle.load(fh)[0]
        history_as_of = (as_of - timedelta(days=1)).isoformat()
        res["dbt_full"] = _run_stage("dbt_full", **common, as_of=history_as_of)
        res["storage_after_full"] = _run_stage("storage", **common)
        res["daily"] = _run_stage("daily", **common)
        res["full_refresh"] = _run_stage("full_refresh", **common, as_of=as_of.isoformat())
        res["report"] = _run_stage("report", **common)
        res["storage"] = _run_stage("storage", **common)
        print(
            "  "
            + ", ".join(f"{k} {res[k]['wall_s']:.1f}s" for k in TIMED_STAGES)
            + f" (load average {res['load_average']})",
            flush=True,
        )
    return res


# The stages a size reports, with how to read their timing.
TIMED_STAGES = ("generate", "load", "dbt_full", "daily", "full_refresh", "report")


def _data_fingerprint(r: dict) -> tuple:
    """What must be identical between repeats of one size."""
    return (
        r["generate"]["rows"],
        r["generate"]["delta_rows"],
        r["load"]["rows_loaded"],
        r["load"]["rows_rejected"],
        r["daily"]["touches_from_delivery"],
    )


def summarise_repeats(runs: list[dict]) -> dict:
    """Median and range of every stage's wall time and peak RSS over the
    repeats of one size, after checking that they produced the same data."""
    if len({json.dumps(_data_fingerprint(r), sort_keys=True) for r in runs}) != 1:
        raise RuntimeError(
            f"benchmark repeats of {runs[0]['target_opportunities']:,} opportunities "
            "produced different data: generation or loading is not deterministic"
        )
    summary: dict[str, Any] = {"repeats": len(runs)}
    for stage in TIMED_STAGES:
        walls = [r[stage]["wall_s"] for r in runs]
        rss = [r[stage]["peak_rss_mb"] for r in runs]
        summary[stage] = {
            "median_s": statistics.median(walls),
            "min_s": min(walls),
            "max_s": max(walls),
            "peak_rss_mb": max(rss),
        }
    return summary


def _node_name(unique_id: str) -> str:
    """model.project.name -> name; test.project.name.0a1b2c3d4e -> name (test)"""
    parts = unique_id.split(".")
    if parts[0] == "test" and len(parts) >= 4:
        return f"{parts[2]} (test)"
    return parts[-1]


def _slowest(nodes: dict[str, float], k: int = 6) -> list[tuple[str, float]]:
    return sorted(((_node_name(n), t) for n, t in nodes.items()), key=lambda x: -x[1])[:k]


def _timing(stage: dict) -> str:
    if stage["min_s"] == stage["max_s"]:
        return f"{stage['median_s']:.1f}s"
    return f"{stage['median_s']:.1f}s ({stage['min_s']:.1f}-{stage['max_s']:.1f})"


def render_markdown(results: list[dict], meta: dict) -> str:
    """``results``: per size, {"runs": [...], "summary": summarise_repeats(runs)}."""
    counts = sorted({r["summary"]["repeats"] for r in results}) or [1]
    repeats = f"{counts[0]}" if len(counts) == 1 else f"{counts[0]}-{counts[-1]}"
    lines = [
        "# Benchmark results",
        "",
        f"Machine: {meta['machine']}. Python {meta['python']}, DuckDB {meta['duckdb']}, "
        f"dbt threads {meta['threads']}. Seed {meta['seed']}. {repeats} run(s) per size "
        "(one load average per run)"
        + (", median (min-max) wall time" if counts[-1] > 1 else "")
        + ". Generated by `python -m campaign_attribution.benchmark`.",
        "",
        "## Wall time per stage",
        "",
        "| opportunities | leads | campaigns | member rows | generate | load | "
        "dbt full build | daily run (incremental) | dbt full refresh | report | warehouse "
        "| load average |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        first, s = r["runs"][0], r["summary"]
        g = first["generate"]
        loads = ", ".join(f"{run['load_average']:.1f}" for run in r["runs"])
        lines.append(
            f"| {g['opportunities']:,} | {first['leads']:,} | {first['campaigns']:,} | "
            f"{g['rows']['raw_campaign_members']:,} | "
            + " | ".join(_timing(s[k]) for k in TIMED_STAGES)
            + f" | {first['storage']['file_mb']:,.0f} MB | {loads} |"
        )
    lines += [
        "",
        "## Peak memory (max RSS) per stage",
        "",
        "| opportunities | generate | load | dbt full build | daily run | dbt full refresh "
        "| report |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        s = r["summary"]
        lines.append(
            f"| {r['runs'][0]['generate']['opportunities']:,} | "
            + " | ".join(f"{s[k]['peak_rss_mb']:,.0f} MB" for k in TIMED_STAGES)
            + " |"
        )
    lines += ["", "## Daily run breakdown (first run)", ""]
    lines += [
        "| opportunities | member rows delivered | reached touches | checkpoint | load "
        "| dbt build | slowest nodes in the daily run |"
    ]
    lines += ["|---:|---:|---:|---:|---:|---:|---|"]
    for r in results:
        first = r["runs"][0]
        d = first["daily"]
        t = d["timings"]
        slow = ", ".join(f"{_node_name(n)} {s:.1f}s" for n, s in d["slowest_nodes"][:4])
        lines.append(
            f"| {first['generate']['opportunities']:,} | {d['delivered_member_rows']:,} "
            f"| {d['touches_from_delivery']:,} | {t.get('checkpoint', 0):.1f}s | "
            f"{t.get('load', 0):.1f}s | {t.get('dbt', 0):.1f}s | {slow} |"
        )
    lines += ["", "## Slowest nodes, full build (first run)", ""]
    for r in results:
        first = r["runs"][0]
        slow = ", ".join(f"{n} {s:.1f}s" for n, s in _slowest(first["dbt_full"]["nodes"]))
        lines.append(f"- {first['generate']['opportunities']:,} opportunities: {slow}")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sizes", type=int, nargs="+", default=[1000, 10000])
    parser.add_argument("--repeats", type=int, default=1, help="Runs per size (median shown).")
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
        if args.stage == "generate":
            args.campaigns = int(args.campaigns)
        result = STAGES[args.stage](args)
        Path(args.work, f"{args.stage}.json").write_text(json.dumps(result, default=str))
        return
    if args.repeats < 1:
        parser.error("--repeats must be at least 1")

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
    results = []
    for n in args.sizes:
        runs = [
            benchmark_size(n, campaigns=args.campaigns, seed=args.seed, keep=args.keep)
            for _ in range(args.repeats)
        ]
        results.append({"runs": runs, "summary": summarise_repeats(runs)})
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "results.json").write_text(json.dumps({"meta": meta, "results": results}, indent=2))
    (args.out / "RESULTS.md").write_text(render_markdown(results, meta))
    print(render_markdown(results, meta))


if __name__ == "__main__":
    main()
