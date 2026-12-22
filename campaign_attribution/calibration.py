"""Do the bootstrap intervals mean what they say? A coverage study.

``analysis.bootstrap_with_roi`` reports 90% percentile intervals for every
campaign's credited pipeline share, rank and expected-revenue ROI. A 90%
interval should contain the quantity it estimates in 90% of repeated
samples. The simulation can check that directly, which real data never
can: keep the marketing plan fixed (same campaigns, budgets and channels:
same ``seed``), re-draw the leads (``lead_seed``) K times, and build and
bootstrap every world through the real pipeline.

For each model and campaign the estimand is the credit the model would
give on average under this plan: approximated by the mean point estimate
over the K worlds (its own standard error is about 1/sqrt(K) of the
between-world spread, small next to an interval's width). Reported:

  coverage of the expected credit   should be close to 90%; lower means
                                    the intervals are too narrow, by deal
                                    count (percentile intervals from a
                                    handful of deals are known to be);
  coverage of the TRUE share        how often the same interval contains
                                    the campaign's true incremental share.
                                    Low coverage here is not a bootstrap
                                    failure: the interval measures sampling
                                    noise around what the MODEL credits,
                                    not the model's distance from causality;
  error budget                      mean interval width against the mean
                                    distance between expected credit and
                                    true share (the model's bias), i.e. how
                                    much of the error is noise vs. model.

    python -m campaign_attribution.calibration --worlds 40 --jobs 8
"""

from __future__ import annotations

import argparse
import dataclasses
import statistics
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import duckdb

from campaign_attribution.analysis import (
    ANALYSIS_SCHEMA,
    MIN_DEALS_FOR_INTERVAL,
    OUTPUT_DIR,
    _build_scenario,
    _ranks,
    _write_table,
    bootstrap_with_roi,
)
from campaign_attribution.build_warehouse import configure_logging
from campaign_attribution.profiles import GeneratorConfig

NOMINAL = 0.90
DEAL_BINS = ((0, MIN_DEALS_FOR_INTERVAL), (MIN_DEALS_FOR_INTERVAL, 30), (30, 10**9))


@dataclass(frozen=True)
class CalibrationTask:
    config: dict
    replicates: int
    workdir: str


def _world(task: CalibrationTask) -> dict:
    """Build one re-drawn world and bootstrap it (runs in a worker process)."""
    configure_logging(False)
    cfg = GeneratorConfig(**task.config)
    work = Path(task.workdir) / f"lead_seed_{cfg.lead_seed}"
    work.mkdir(parents=True, exist_ok=True)
    db = work / "warehouse.duckdb"
    t0 = time.perf_counter()
    _build_scenario(db, cfg, {}, target_dir=work)
    con = duckdb.connect(str(db))
    try:
        shares, roi = bootstrap_with_roi(con, task.replicates, seed=cfg.lead_seed or 0)
        truth = con.execute(
            "select campaign_id, "
            "true_incremental_pipeline_usd / sum(true_incremental_pipeline_usd) over (), "
            "shapley_pipeline_usd / sum(shapley_pipeline_usd) over () "
            "from simulation.sim_campaign_ground_truth"
        ).fetchall()
    finally:
        con.close()
    db.unlink(missing_ok=True)
    return {
        "lead_seed": cfg.lead_seed,
        "shares": shares,
        "roi": roi,
        "truth": {c: (loo, shap) for c, loo, shap in truth},
        "seconds": time.perf_counter() - t0,
    }


def _bin(deals: int) -> str:
    for lo, hi in DEAL_BINS:
        if lo <= deals < hi:
            return f"{lo}-{hi - 1}" if hi < 10**9 else f"{lo}+"
    raise AssertionError(deals)


def summarise(worlds: list[dict]) -> tuple[list[tuple], list[tuple]]:
    """(coverage rows, error-budget rows)."""
    # Estimands: mean point estimate per (model, campaign) over the worlds.
    share_points: dict[tuple[str, int], list[float]] = defaultdict(list)
    roi_points: dict[tuple[str, int], list[float]] = defaultdict(list)
    for w in worlds:
        for row in w["shares"]:
            share_points[(row[0], row[1])].append(row[3])
        for row in w["roi"]:
            roi_points[(row[0], row[1])].append(row[4])
    target_share = {k: statistics.fmean(v) for k, v in share_points.items()}
    target_roi = {k: statistics.fmean(v) for k, v in roi_points.items()}
    true_loo = defaultdict(list)
    true_shapley = defaultdict(list)
    for w in worlds:
        for c, (loo, shap) in w["truth"].items():
            true_loo[c].append(loo)
            true_shapley[c].append(shap)
    truth = {
        "leave_one_out": {c: statistics.fmean(v) for c, v in true_loo.items()},
        "shapley": {c: statistics.fmean(v) for c, v in true_shapley.items()},
    }
    models = sorted({m for m, _ in target_share})
    target_rank = {
        m: _ranks({c: s for (mm, c), s in target_share.items() if mm == m}) for m in models
    }

    hits: dict[tuple[str, str, str], list[bool]] = defaultdict(list)
    for w in worlds:
        for model, c, _, _, lo, hi, _, rank_lo, rank_hi, _, _, deals in w["shares"]:
            b = _bin(deals)
            for key in ((model, b), (model, "all")):
                hits[(*key, "share")].append(lo <= target_share[(model, c)] <= hi)
                hits[(*key, "rank")].append(rank_lo <= target_rank[model][c] <= rank_hi)
                for basis, values in truth.items():
                    hits[(*key, f"true_share_{basis}")].append(lo <= values.get(c, 0.0) <= hi)
        for model, c, _, _, _, lo, hi, _, _, deals in w["roi"]:
            for key in ((model, _bin(deals)), (model, "all")):
                hits[(*key, "roi")].append(lo <= target_roi[(model, c)] <= hi)
    coverage = [
        (model, quantity, deals, len(v), NOMINAL, sum(v) / len(v))
        for (model, deals, quantity), v in sorted(hits.items())
    ]

    budget = []
    for m in models:
        widths = [row[5] - row[4] for w in worlds for row in w["shares"] if row[0] == m]
        spread = [
            statistics.stdev(v) for (mm, _), v in share_points.items() if mm == m and len(v) > 1
        ]
        keys = [k for k in target_share if k[0] == m]
        bias = {
            basis: statistics.fmean(abs(target_share[k] - values.get(k[1], 0.0)) for k in keys)
            for basis, values in truth.items()
        }
        budget.append(
            (
                m,
                len(worlds),
                statistics.fmean(widths),
                statistics.fmean(spread),
                bias["leave_one_out"],
                bias["shapley"],
            )
        )
    return coverage, budget


COVERAGE_COLUMNS = {
    "attribution_model": "varchar",
    "quantity": "varchar",
    "credited_deals": "varchar",
    "intervals": "integer",
    "nominal": "double",
    "coverage": "double",
}
BUDGET_COLUMNS = {
    "attribution_model": "varchar",
    "worlds": "integer",
    "mean_interval_width": "double",
    "sd_share_across_worlds": "double",
    "mean_abs_bias_vs_loo_truth": "double",
    "mean_abs_bias_vs_shapley_truth": "double",
}


def main(argv: list[str] | None = None) -> None:
    from campaign_attribution.analysis import _run_in_pool

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default="warehouse.duckdb", help="Warehouse to write results to.")
    parser.add_argument("--worlds", type=int, default=40, help="Re-drawn lead populations.")
    parser.add_argument("--replicates", type=int, default=200, help="Bootstrap replicates.")
    parser.add_argument("--leads", type=int, default=GeneratorConfig().n_leads)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--workdir", help="Where world databases go (default: a temp dir).")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)
    base = GeneratorConfig(n_leads=args.leads)
    with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
        tasks = [
            CalibrationTask(
                {**dataclasses.asdict(base), "lead_seed": 5000 + k}, args.replicates, tmp
            )
            for k in range(args.worlds)
        ]
        worlds = _run_in_pool(_world, tasks, args.jobs)
    coverage, budget = summarise(worlds)
    con = duckdb.connect(str(Path(args.db).resolve()))
    try:
        _write_table(con, "calibration_coverage", COVERAGE_COLUMNS, coverage)
        _write_table(con, "calibration_error_budget", BUDGET_COLUMNS, budget)
    finally:
        con.close()
    print(f"Results in schema '{ANALYSIS_SCHEMA}' of {args.db} and as CSV in {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
