"""Statistical analyses of the attribution results (Python side).

dbt does the transforms; this module does what SQL is poor at:

  bootstrap     How certain is each campaign's credited share? Resamples
                opportunities with replacement (and, for the Markov model,
                also the training journeys, refitting the chain each time)
                and reports percentile intervals for every campaign's share
                of credited pipeline, its rank interval and the probability
                that it is a top-5 campaign. Wide intervals mean a ranking
                difference is noise, not signal.

  robustness    Do the conclusions survive a different world? Re-simulates
                and rebuilds the warehouse under alternative seeds and
                tracking quality, and re-runs attribution with whole
                channels removed from tracking, then records how well each
                model recovers the simulated ground truth in each scenario
                and how much campaign rankings move.

    python -m campaign_attribution.analysis bootstrap --db warehouse.duckdb
    python -m campaign_attribution.analysis robustness --db warehouse.duckdb

  stability     Are the conclusions an accident of one random world?
                Re-simulates the default world under N seeds and records,
                per seed, each model's accuracy against that world's ground
                truth and its credit-to-truth ratio per campaign type and
                channel. Summaries: how often each model wins, the spread of
                its error, and whether its bias towards a campaign type has
                the same sign in every world (exact two-sided sign test).

  sensitivity   Which assumptions drive the conclusions? Sweeps conversion
                strength, baseline (non-marketing) conversion, tracking loss,
                sales-cycle length and the causal mechanism itself
                (independent vs cumulative touch effects) over several seeds.

    python -m campaign_attribution.analysis stability --seeds 10 --jobs 4
    python -m campaign_attribution.analysis sensitivity --seeds 3 --jobs 4

Statistical scope: the bootstrap measures sampling variability of the
observed deals given the model (not model or specification error); the
seed and sensitivity studies measure how the simulation's randomness and
assumptions move the results. None of them makes an attribution model a
causal estimate: accuracy is measured against the simulation's own
ground truth, which exists only because the data is simulated.

Results are written to the ``analysis`` schema of the warehouse (read by
the HTML report and the dashboard) and as CSV files under
``target/analysis/``.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import logging
import math
import multiprocessing
import random
import statistics
import tempfile
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

import duckdb

from campaign_attribution.build_warehouse import (
    add_generator_args,
    config_from_args,
    configure_logging,
)
from campaign_attribution.extract import render_extract
from campaign_attribution.generator import simulate_world, simulation_tables
from campaign_attribution.loader import load_warehouse
from campaign_attribution.markov import removal_effects
from campaign_attribution.pipeline import REPO_ROOT, PipelineError, describe_failures, run_dbt
from campaign_attribution.profiles import GeneratorConfig

log = logging.getLogger("campaign_attribution.analysis")

ANALYSIS_SCHEMA = "analysis"
OUTPUT_DIR = REPO_ROOT / "target" / "analysis"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _percentile(sorted_values: Sequence[float], q: float) -> float:
    """Linear-interpolated percentile of an already sorted sequence."""
    if not sorted_values:
        return float("nan")
    pos = (len(sorted_values) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(sorted_values) - 1)
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (pos - lo)


def _ranks(shares: dict[int, float]) -> dict[int, int]:
    """Dense 1-based rank by share descending (ties broken by campaign id)."""
    order = sorted(shares, key=lambda c: (-shares[c], c))
    return {c: i + 1 for i, c in enumerate(order)}


def _spearman(a: dict[int, float], b: dict[int, float]) -> float:
    """Spearman rank correlation over campaigns credited in BOTH a and b
    (a campaign removed from tracking would otherwise lower the score by
    construction rather than by reshuffling the others)."""
    keys = sorted(k for k in set(a) & set(b) if a[k] > 0 and b[k] > 0)
    n = len(keys)
    if n < 3:
        return float("nan")
    ra, rb = _ranks({k: a[k] for k in keys}), _ranks({k: b[k] for k in keys})
    d2 = sum((ra[k] - rb[k]) ** 2 for k in keys)
    return 1 - 6 * d2 / (n * (n * n - 1))


def _write_table(
    con: duckdb.DuckDBPyConnection, name: str, columns: dict[str, str], rows: list[tuple]
) -> None:
    """Replace analysis.<name> with ``rows`` and mirror it to a CSV file."""
    con.execute(f"create schema if not exists {ANALYSIS_SCHEMA}")
    ddl = ", ".join(f"{c} {t}" for c, t in columns.items())
    con.execute(f"create or replace table {ANALYSIS_SCHEMA}.{name} ({ddl})")
    if rows:
        placeholders = ", ".join("?" * len(columns))
        con.executemany(f"insert into {ANALYSIS_SCHEMA}.{name} values ({placeholders})", rows)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_DIR / f"{name}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)
    log.info("wrote %s.%s (%d rows)", ANALYSIS_SCHEMA, name, len(rows))


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OpportunityCredits:
    amount: float
    credits: dict[int, float]  # campaign_id -> credit (sums to 1)
    expected: float = 0.0  # expected revenue: amount x stage win probability


def _campaign_totals(opps: Sequence[OpportunityCredits], field: str) -> dict[int, float]:
    totals: dict[int, float] = defaultdict(float)
    for o in opps:
        value = getattr(o, field)
        for c, w in o.credits.items():
            totals[c] += w * value
    return totals


def _campaign_shares(opps: Sequence[OpportunityCredits]) -> dict[int, float]:
    totals = _campaign_totals(opps, "amount")
    grand = sum(totals.values())
    return {c: v / grand for c, v in totals.items()} if grand else {}


def _roi(expected: dict[int, float], budgets: dict[int, float]) -> dict[int, float]:
    """Expected-revenue ROI per campaign, as in fct_campaign_attribution_roi."""
    return {c: (expected.get(c, 0.0) - b) / b for c, b in budgets.items() if b and b > 0}


def _markov_credits(campaigns: Sequence[int], weights: dict[int, float]) -> dict[int, float]:
    """Mirror of int_attribution__markov: normalise campaign weights over an
    opportunity's touches, equal split if every weight is zero."""
    raw = [weights.get(c, 0.0) for c in campaigns]
    if max(raw, default=0.0) <= 0:
        raw = [1.0] * len(campaigns)
    total = sum(raw)
    out: dict[int, float] = defaultdict(float)
    for c, w in zip(campaigns, raw, strict=True):
        out[c] += w / total
    return dict(out)


def bootstrap(con: duckdb.DuckDBPyConnection, n_boot: int = 200, seed: int = 0) -> list[tuple]:
    """Percentile bootstrap of campaign pipeline shares (see bootstrap_with_roi)."""
    return bootstrap_with_roi(con, n_boot, seed)[0]


def bootstrap_with_roi(
    con: duckdb.DuckDBPyConnection, n_boot: int = 200, seed: int = 0
) -> tuple[list[tuple], list[tuple]]:
    """Percentile bootstrap of campaign pipeline shares and expected-revenue
    ROI for every model. Returns (share rows, ROI rows).

    Resampling unit: the LEAD. Each replicate draws leads with replacement;
    a drawn lead brings its journey (the Markov chain's training data) and
    its opportunity, if it has one, with its touches. Rule-based credits
    are fixed by the touches; the Markov weights are refitted on the
    drawn journeys before re-crediting. Drawing journeys and opportunities
    from the same leads keeps their dependence (a converted lead's journey
    and its opportunity move together), which resampling them separately
    ignored. In this simulation a lead has at most one opportunity; with
    real data, several opportunities of one account would make the
    ACCOUNT the unit to resample.

    ROI: each replicate recomputes every campaign's credited expected
    revenue (credit x amount x stage win probability, as in
    fct_campaign_attribution_roi) over the drawn deals and divides by the
    campaign's budget, which is fixed. ``boot_frac_roi_positive`` is the
    share of replicates with ROI > 0 (a bootstrap proportion, not a
    Bayesian posterior probability).

    ``credited_opportunities`` is the number of deals behind each
    estimate. Percentile intervals from a handful of deals are too narrow
    (a campaign credited on one deal has an interval that just reflects
    whether that deal was drawn): campaign_attribution.calibration measures
    the actual coverage, and the report and dashboard flag intervals with
    fewer than MIN_DEALS_FOR_INTERVAL deals.

    What the intervals measure: sampling noise in the observed deals,
    given the model. They say nothing about whether the model's credit is
    causal (see the calibration study: they rarely cover the TRUE
    incremental share).
    """
    rng = random.Random(seed)
    rows = con.execute(
        "select attribution_model, opportunity_id, amount_usd, campaign_id, credit "
        "from marts.fct_attribution_credits where attribution_model != 'markov'"
    ).fetchall()
    expected_value = dict(
        con.execute(
            "select o.opportunity_id, o.amount_usd * coalesce(p.win_probability, 0) "
            "from staging.stg_opportunities o "
            "left join seeds.opportunity_stage_probabilities p on o.stage = p.stage"
        ).fetchall()
    )
    budgets = {
        c: float(b)
        for c, b in con.execute(
            "select campaign_id, budget_usd from staging.stg_campaigns"
        ).fetchall()
    }
    by_model: dict[str, dict[int, OpportunityCredits]] = defaultdict(dict)
    for model, opp, amount, campaign, credit in rows:
        o = by_model[model].setdefault(
            opp,
            OpportunityCredits(float(amount), defaultdict(float), float(expected_value[opp])),
        )
        o.credits[campaign] += credit

    touches = {
        opp: (opp, amount, list(path))
        for opp, amount, path in con.execute(
            "select opportunity_id, any_value(amount_usd), "
            "list(campaign_id order by touch_rank) "
            "from intermediate.int_opportunity_touches group by opportunity_id"
        ).fetchall()
    }
    lead_of_opp = dict(
        con.execute(
            "select o.opportunity_id, c.lead_id from staging.stg_opportunities o "
            "inner join staging.stg_contacts c on o.contact_id = c.contact_id"
        ).fetchall()
    )
    leads = [
        (lead, list(path), bool(conv))
        for lead, path, conv in con.execute(
            "select lead_id, campaign_path, is_converted from intermediate.int_lead_journeys "
            "order by lead_id"
        ).fetchall()
    ]
    opps_of_lead: dict[int, list[int]] = defaultdict(list)
    for opp in sorted(touches):
        opps_of_lead[lead_of_opp[opp]].append(opp)
    # A deal whose lead has no journey row (cannot happen with an attributed
    # deal, but keep it in the population rather than drop it silently).
    journey_leads = {lead for lead, _, _ in leads}
    for opp in sorted(touches):
        if lead_of_opp[opp] not in journey_leads:
            leads.append((lead_of_opp[opp], [], False))
            journey_leads.add(lead_of_opp[opp])
    names = dict(
        con.execute("select campaign_id, campaign_name from staging.stg_campaigns").fetchall()
    )

    def markov_opps(weights: dict[int, float], opp_ids: Sequence[int]) -> list[OpportunityCredits]:
        return [
            OpportunityCredits(
                float(touches[o][1]),
                _markov_credits(touches[o][2], weights),
                float(expected_value[o]),
            )
            for o in opp_ids
        ]

    def journeys(sample: Sequence[tuple]) -> list[tuple[list[int], bool]]:
        return [(path, conv) for _, path, conv in sample if path]

    point_opps = {m: list(opps.values()) for m, opps in by_model.items()}
    point_opps["markov"] = markov_opps(removal_effects(journeys(leads)).weights, sorted(touches))
    point = {m: _campaign_shares(opps) for m, opps in point_opps.items()}
    point_roi = {
        m: _roi(_campaign_totals(opps, "expected"), budgets) for m, opps in point_opps.items()
    }
    deals = {
        m: Counter(c for o in opps for c, w in o.credits.items() if w > 0)
        for m, opps in point_opps.items()
    }

    samples: dict[str, list[dict[int, float]]] = defaultdict(list)
    roi_samples: dict[str, list[dict[int, float]]] = defaultdict(list)
    t0 = time.perf_counter()
    for _ in range(n_boot):
        drawn = [leads[rng.randrange(len(leads))] for _ in leads]
        opp_ids = [o for lead, _, _ in drawn for o in opps_of_lead.get(lead, ())]
        for model, opps in sorted(by_model.items()):
            ordered = [opps[o] for o in opp_ids if o in opps]
            samples[model].append(_campaign_shares(ordered))
            roi_samples[model].append(_roi(_campaign_totals(ordered, "expected"), budgets))
        weights = removal_effects(journeys(drawn)).weights
        m_opps = markov_opps(weights, opp_ids)
        samples["markov"].append(_campaign_shares(m_opps))
        roi_samples["markov"].append(_roi(_campaign_totals(m_opps, "expected"), budgets))
    log.info(
        "bootstrap: %d replicates x %d models over %d leads in %.1fs",
        n_boot,
        len(samples),
        len(leads),
        time.perf_counter() - t0,
    )

    out = []
    for model in sorted(samples):
        campaigns = sorted(set(point[model]) | {c for s in samples[model] for c in s})
        point_ranks = _ranks({c: point[model].get(c, 0.0) for c in campaigns})
        replicate_ranks = [_ranks({c: s.get(c, 0.0) for c in campaigns}) for s in samples[model]]
        for c in campaigns:
            shares = sorted(s.get(c, 0.0) for s in samples[model])
            ranks = sorted(r[c] for r in replicate_ranks)
            out.append(
                (
                    model,
                    c,
                    names.get(c),
                    point[model].get(c, 0.0),
                    _percentile(shares, 0.05),
                    _percentile(shares, 0.95),
                    point_ranks[c],
                    int(_percentile(ranks, 0.05)),
                    int(round(_percentile(ranks, 0.95))),
                    sum(r[c] <= 5 for r in replicate_ranks) / n_boot,
                    n_boot,
                    deals[model][c],
                )
            )
    roi_rows = []
    for model in sorted(roi_samples):
        for c in sorted(point_roi[model]):
            values = sorted(s[c] for s in roi_samples[model])
            roi_rows.append(
                (
                    model,
                    c,
                    names.get(c),
                    budgets[c],
                    point_roi[model][c],
                    _percentile(values, 0.05),
                    _percentile(values, 0.95),
                    sum(v > 0 for v in values) / n_boot,
                    n_boot,
                    deals[model][c],
                )
            )
    return out, roi_rows


BOOTSTRAP_COLUMNS = {
    "attribution_model": "varchar",
    "campaign_id": "integer",
    "campaign_name": "varchar",
    "pipeline_share": "double",
    "share_p05": "double",
    "share_p95": "double",
    "pipeline_rank": "integer",
    "rank_p05": "integer",
    "rank_p95": "integer",
    "prob_top5": "double",
    "replicates": "integer",
    "credited_opportunities": "integer",
}


ROI_COLUMNS = {
    "attribution_model": "varchar",
    "campaign_id": "integer",
    "campaign_name": "varchar",
    "budget_usd": "double",
    "roi_point": "double",
    "roi_p05": "double",
    "roi_p95": "double",
    "boot_frac_roi_positive": "double",
    "replicates": "integer",
    "credited_opportunities": "integer",
}

# Fewer credited deals than this: the percentile interval is not reported as
# reliable (see campaign_attribution.calibration for the measured coverage).
MIN_DEALS_FOR_INTERVAL = 10


# ---------------------------------------------------------------------------
# Robustness scenarios
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    overrides: dict = dataclasses.field(default_factory=dict)  # GeneratorConfig fields
    dbt_vars: dict = dataclasses.field(default_factory=dict)


def default_scenarios(base: GeneratorConfig) -> list[Scenario]:
    return [
        Scenario("baseline", "Default simulation"),
        Scenario("seed_7", "Different random world (seed 7)", {"seed": 7}),
        Scenario("seed_99", "Different random world (seed 99)", {"seed": 99}),
        Scenario(
            "perfect_tracking",
            "No lost touches, late syncs, duplicates or dirty labels",
            {
                "tracking_loss_rate": 0.0,
                "late_arrival_rate": 0.0,
                "duplicate_delivery_rate": 0.0,
                "missing_lead_source_rate": 0.0,
                "dirty_channel_label_rate": 0.0,
            },
        ),
        Scenario(
            "heavy_tracking_loss",
            "25% of non-first touches never recorded",
            {"tracking_loss_rate": 0.25},
        ),
        Scenario(
            "no_paid_social",
            "Paid Social touches dropped from attribution",
            dbt_vars={"excluded_channels": ["Paid Social"]},
        ),
        Scenario(
            "no_webinar",
            "Webinar touches dropped from attribution",
            dbt_vars={"excluded_channels": ["Webinar"]},
        ),
    ]


def _build_scenario(
    db: Path, cfg: GeneratorConfig, dbt_vars: dict, target_dir: Path | None = None
) -> dict[str, float]:
    """Simulate ``cfg``, load it into ``db`` and build; return the world's
    ground-truth position diagnostics (see generator.World.diagnostics)."""
    world = simulate_world(cfg)
    con = duckdb.connect(str(db))
    try:
        data = render_extract(world, cfg.as_of)
        data.update(simulation_tables(world))
        load_warehouse(con, data, cfg.as_of)
    finally:
        con.close()
    _rerun_attribution(db, cfg, dbt_vars, full=True, target_dir=target_dir)
    return world.diagnostics


def _rerun_attribution(
    db: Path, cfg: GeneratorConfig, dbt_vars: dict, full: bool, target_dir: Path | None = None
) -> None:
    vars_ = json.dumps({"as_of_date": cfg.as_of.isoformat(), **dbt_vars})
    if full:  # fresh database: seeds, snapshots and models (tests run in the main build)
        steps = [["build", "--exclude-resource-type", "test", "unit_test"]]
    else:  # same raw data, only the attribution inputs change
        # Both attribution inputs depend on excluded_channels: the touches
        # (rule-based models) and the journeys the Markov chain is fitted on.
        steps = [["run", "--select", "int_opportunity_touches+", "int_lead_journeys+"]]
    # Parallel workers need their own target dir (manifest, partial parse).
    paths = (
        ["--target-path", str(target_dir / "target"), "--log-path", str(target_dir / "logs")]
        if target_dir
        else []
    )
    for step in steps:
        res = run_dbt([*step, "--vars", vars_, "--quiet", *paths], db)
        if not res.success:
            raise PipelineError(f"dbt {step[0]} failed for {db.name}: {describe_failures(res)}")


def _scenario_results(db: Path) -> tuple[list[tuple], dict[str, dict[int, float]]]:
    con = duckdb.connect(str(db))
    try:
        evaluation = con.execute(
            "select attribution_model, share_error_tvd, rank_correlation, top5_overlap, "
            "accuracy_rank from marts.fct_attribution_model_evaluation"
        ).fetchall()
        shares: dict[str, dict[int, float]] = defaultdict(dict)
        for model, campaign, share in con.execute(
            "select attribution_model, campaign_id, coalesce(pipeline_share_of_model, 0) "
            "from marts.fct_campaign_attribution_roi"
        ).fetchall():
            shares[model][campaign] = share
    finally:
        con.close()
    return evaluation, shares


def robustness(base: GeneratorConfig, scenarios: Sequence[Scenario], workdir: Path) -> list[tuple]:
    """Build every scenario in its own DuckDB file and collect evaluation rows.

    Scenarios that only change dbt vars reuse the baseline world (copying
    its database), so their differences come from the attribution inputs
    alone. Rank stability is measured against the baseline for scenarios on
    the same world (same seed); for re-seeded worlds the campaigns are
    different, so only accuracy against their own ground truth is comparable.
    """
    rows = []
    baseline_db = workdir / "baseline.duckdb"
    baseline_shares: dict[str, dict[int, float]] = {}
    for s in scenarios:
        t0 = time.perf_counter()
        cfg = dataclasses.replace(base, **s.overrides)
        if s.name == "baseline" or s.overrides:
            db = workdir / f"{s.name}.duckdb"
            _build_scenario(db, cfg, s.dbt_vars)
        else:
            db = workdir / f"{s.name}.duckdb"
            db.write_bytes(baseline_db.read_bytes())
            _rerun_attribution(db, cfg, s.dbt_vars, full=False)
        evaluation, shares = _scenario_results(db)
        if s.name == "baseline":
            baseline_shares = shares
        same_world = cfg.seed == base.seed
        for model, tvd, rank_corr, top5, acc_rank in evaluation:
            stability = (
                _spearman(baseline_shares.get(model, {}), shares[model])
                if same_world and baseline_shares
                else None
            )
            rows.append((s.name, s.description, model, tvd, rank_corr, top5, acc_rank, stability))
        log.info("scenario %s built and evaluated in %.1fs", s.name, time.perf_counter() - t0)
    return rows


ROBUSTNESS_COLUMNS = {
    "scenario": "varchar",
    "scenario_description": "varchar",
    "attribution_model": "varchar",
    "share_error_tvd": "double",
    "rank_correlation_with_truth": "double",
    "top5_overlap": "integer",
    "accuracy_rank": "integer",
    "rank_stability_vs_baseline": "double",
}


# ---------------------------------------------------------------------------
# Repeated simulations: seed stability and assumption sweeps
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WorldTask:
    study: str  # e.g. "seed", "tracking_loss"
    setting: str  # human-readable value of the varied assumption
    config: dict  # GeneratorConfig fields
    workdir: str


def _evaluate_world(task: WorldTask) -> dict:
    """Simulate, load and build one world; return its evaluation and bias.

    Runs in a worker process (each has its own dbt target dir and database).
    """
    configure_logging(False)
    cfg = GeneratorConfig(**task.config)
    work = Path(task.workdir) / f"{task.study}_{task.setting}_{cfg.seed}".replace(" ", "_")
    work.mkdir(parents=True, exist_ok=True)
    db = work / "warehouse.duckdb"
    t0 = time.perf_counter()
    diagnostics = _build_scenario(db, cfg, {}, target_dir=work)
    con = duckdb.connect(str(db))
    try:
        journey_accuracy = con.execute(
            "select truth_basis, attribution_model, journey_split_error, accuracy_rank "
            "from marts.fct_attribution_journey_accuracy"
        ).fetchall()
        truth_sensitivity = con.execute(
            "select truth_basis, attribution_model, share_error_tvd, rank_correlation, "
            "accuracy_rank from marts.fct_attribution_truth_sensitivity"
        ).fetchall()
        evaluation = con.execute(
            "select attribution_model, share_error_tvd, rank_correlation, accuracy_rank "
            "from marts.fct_attribution_model_evaluation"
        ).fetchall()
        bias = con.execute(
            "select dimension, dimension_value, attribution_model, credit_to_truth_ratio "
            "from marts.fct_attribution_bias where dimension in ('campaign_type', 'channel') "
            "and true_share > 0"
        ).fetchall()
        opportunities = con.execute("select count(*) from staging.stg_opportunities").fetchall()
    finally:
        con.close()
    db.unlink(missing_ok=True)
    return {
        "task": task,
        "seed": cfg.seed,
        "evaluation": evaluation,
        "bias": bias,
        "truth_sensitivity": truth_sensitivity,
        "journey_accuracy": journey_accuracy,
        "diagnostics": diagnostics,
        "opportunities": opportunities[0][0],
        "seconds": time.perf_counter() - t0,
    }


_T = TypeVar("_T")
_R = TypeVar("_R")


def _run_in_pool(func: Callable[[_T], _R], tasks: Sequence[_T], jobs: int) -> list[_R]:
    """``[func(t) for t in tasks]``, in ``jobs`` worker processes."""
    if jobs <= 1:
        return [func(t) for t in tasks]
    ctx = multiprocessing.get_context("spawn")  # dbt and DuckDB are not fork-safe
    with ProcessPoolExecutor(max_workers=jobs, mp_context=ctx) as pool:
        return list(pool.map(func, tasks))


def _run_worlds(tasks: list[WorldTask], jobs: int) -> list[dict]:
    return _run_in_pool(_evaluate_world, tasks, jobs)


def sign_test_p(positives: int, n: int) -> float:
    """Exact two-sided sign test: P(a split at least this lopsided) when each
    of n independent outcomes is positive with probability 1/2."""
    if n == 0:
        return float("nan")
    k = min(positives, n - positives)
    tail = sum(math.comb(n, i) for i in range(k + 1)) / 2**n
    return min(1.0, 2 * tail)


def holm_adjust(p_values: Sequence[float]) -> list[float]:
    """Holm-Bonferroni adjusted p-values (family-wise error control, valid
    under any dependence between the tests). NaN inputs stay NaN and do not
    count towards the family size."""
    order = sorted((p, i) for i, p in enumerate(p_values) if not math.isnan(p))
    m = len(order)
    out = [float("nan")] * len(p_values)
    running = 0.0
    for k, (p, i) in enumerate(order):
        running = max(running, min(1.0, (m - k) * p))
        out[i] = running
    return out


def summarise_stability(results: list[dict]) -> tuple[list[tuple], list[tuple]]:
    """Per-model accuracy spread across worlds, and per-group bias consistency."""
    by_model: dict[str, list[tuple[float, float, int]]] = defaultdict(list)
    winners: list[str] = []
    for r in results:
        best = min(r["evaluation"], key=lambda e: (e[3], e[0]))
        winners.append(best[0])
        for model, tvd, rho, rank in r["evaluation"]:
            by_model[model].append((tvd, rho, rank))
    n = len(results)
    model_rows = []
    for model, vals in sorted(by_model.items()):
        tvds = [v[0] for v in vals]
        model_rows.append(
            (
                model,
                n,
                statistics.fmean(tvds),
                statistics.stdev(tvds) if len(tvds) > 1 else 0.0,
                min(tvds),
                max(tvds),
                statistics.fmean(v[1] for v in vals if v[1] is not None),
                statistics.fmean(v[2] for v in vals),
                winners.count(model),
                winners.count(model) / n,
            )
        )
    ratios: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    for r in results:
        for dim, value, model, ratio in r["bias"]:
            if ratio is not None:
                ratios[(dim, value, model)].append(ratio)
    bias_rows = []
    for (dim, value, model), vals in sorted(ratios.items()):
        over = sum(v > 1 for v in vals)
        under = sum(v < 1 for v in vals)  # exact ties carry no sign: left out of the test
        bias_rows.append(
            (
                dim,
                value,
                model,
                len(vals),
                statistics.fmean(vals),
                min(vals),
                max(vals),
                over / len(vals),
                sign_test_p(over, over + under),
            )
        )
    # Every (group, model) cell is one test; control the family-wise error.
    adjusted = holm_adjust([row[-1] for row in bias_rows])
    bias_rows = [(*row, p) for row, p in zip(bias_rows, adjusted, strict=True)]
    return model_rows, bias_rows


STABILITY_COLUMNS = {
    "attribution_model": "varchar",
    "worlds": "integer",
    "mean_share_error_tvd": "double",
    "sd_share_error_tvd": "double",
    "min_share_error_tvd": "double",
    "max_share_error_tvd": "double",
    "mean_rank_correlation": "double",
    "mean_accuracy_rank": "double",
    "times_most_accurate": "integer",
    "share_most_accurate": "double",
}
BIAS_COLUMNS = {
    "dimension": "varchar",
    "dimension_value": "varchar",
    "attribution_model": "varchar",
    "worlds": "integer",
    "mean_credit_to_truth_ratio": "double",
    "min_credit_to_truth_ratio": "double",
    "max_credit_to_truth_ratio": "double",
    "share_of_worlds_overcredited": "double",
    "sign_test_p": "double",
    "holm_p": "double",
}
WORLD_COLUMNS = {
    "study": "varchar",
    "setting": "varchar",
    "seed": "integer",
    "opportunities": "integer",
    "attribution_model": "varchar",
    "share_error_tvd": "double",
    "rank_correlation": "double",
    "accuracy_rank": "integer",
}


def _world_rows(results: list[dict]) -> list[tuple]:
    return [
        (r["task"].study, r["task"].setting, r["seed"], r["opportunities"], m, tvd, rho, rank)
        for r in results
        for m, tvd, rho, rank in r["evaluation"]
    ]


def stability_tasks(base: GeneratorConfig, n_seeds: int, workdir: Path) -> list[WorldTask]:
    seeds = [base.seed, *[1000 + i for i in range(1, n_seeds)]]
    return [
        WorldTask("seed", str(s), {**dataclasses.asdict(base), "seed": s}, str(workdir))
        for s in seeds
    ]


def sweeps(base: GeneratorConfig) -> dict[str, list[tuple[str, dict]]]:
    """One-assumption-at-a-time settings, relative to ``base`` (so the labels
    stay true when the base world is configured differently). The base
    setting itself is the shared "default" study."""

    def scaled(factor: float, *fields: str) -> dict:
        return {f: getattr(base, f) * factor for f in fields}

    effect = ("mql_multiplier", "opportunity_multiplier")
    baseline = ("baseline_mql_rate", "baseline_opportunity_rate")
    return {
        "conversion_strength": [("x0.5", scaled(0.5, *effect)), ("x2", scaled(2.0, *effect))],
        "baseline_conversion": [("x0.5", scaled(0.5, *baseline)), ("x2", scaled(2.0, *baseline))],
        "tracking_loss": [
            ("0%", {"tracking_loss_rate": 0.0}),
            ("20%", {"tracking_loss_rate": 0.2}),
            ("40%", {"tracking_loss_rate": 0.4}),
        ],
        "sales_cycle": [
            ("x0.5", scaled(0.5, "sales_cycle_multiplier")),
            ("x2", scaled(2.0, "sales_cycle_multiplier")),
        ],
        "touch_effect_mode": [("cumulative", {"touch_effect_mode": "cumulative"})],
    }


def sensitivity_tasks(base: GeneratorConfig, n_seeds: int, workdir: Path) -> list[WorldTask]:
    seeds = [base.seed, *[1000 + i for i in range(1, n_seeds)]]
    tasks = [
        WorldTask("default", "default", {**dataclasses.asdict(base), "seed": s}, str(workdir))
        for s in seeds
    ]
    for study, settings in sweeps(base).items():
        for setting, overrides in settings:
            for s in seeds:
                cfg = {**dataclasses.asdict(base), **overrides, "seed": s}
                tasks.append(WorldTask(study, setting, cfg, str(workdir)))
    return tasks


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Attribution uncertainty and robustness")
    parser.add_argument(
        "analysis", choices=["bootstrap", "robustness", "stability", "sensitivity", "all"]
    )
    parser.add_argument("--db", default="warehouse.duckdb", help="Warehouse to write results to.")
    parser.add_argument("--replicates", type=int, default=200, help="Bootstrap replicates.")
    parser.add_argument("--bootstrap-seed", type=int, default=0)
    parser.add_argument("--workdir", help="Where scenario databases go (default: a temp dir).")
    parser.add_argument(
        "--seeds",
        type=int,
        help="Worlds per setting (default: 30 for stability, 3 for sensitivity).",
    )
    parser.add_argument("--jobs", type=int, default=4, help="Worlds built in parallel.")
    add_generator_args(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)

    db = Path(args.db).resolve()
    if args.analysis in {"bootstrap", "all"}:
        con = duckdb.connect(str(db))
        try:
            rows, roi_rows = bootstrap_with_roi(con, args.replicates, args.bootstrap_seed)
            _write_table(con, "bootstrap_campaign_shares", BOOTSTRAP_COLUMNS, rows)
            _write_table(con, "bootstrap_campaign_roi", ROI_COLUMNS, roi_rows)
        finally:
            con.close()
    if args.analysis in {"robustness", "all"}:
        base = config_from_args(args)
        with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
            rows = robustness(base, default_scenarios(base), Path(tmp))
        con = duckdb.connect(str(db))
        try:
            _write_table(con, "robustness_scenarios", ROBUSTNESS_COLUMNS, rows)
        finally:
            con.close()
    if args.analysis in {"stability", "all"}:
        base = config_from_args(args)
        with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
            results = _run_worlds(stability_tasks(base, args.seeds or 30, Path(tmp)), args.jobs)
        model_rows, bias_rows = summarise_stability(results)
        con = duckdb.connect(str(db))
        try:
            _write_table(con, "seed_stability", STABILITY_COLUMNS, model_rows)
            _write_table(con, "seed_bias_consistency", BIAS_COLUMNS, bias_rows)
            _write_table(con, "seed_worlds", WORLD_COLUMNS, _world_rows(results))
        finally:
            con.close()
    if args.analysis in {"sensitivity", "all"}:
        base = config_from_args(args)
        n_seeds = args.seeds or 3
        with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
            results = _run_worlds(sensitivity_tasks(base, n_seeds, Path(tmp)), args.jobs)
        con = duckdb.connect(str(db))
        try:
            _write_table(con, "sensitivity_worlds", WORLD_COLUMNS, _world_rows(results))
        finally:
            con.close()
    print(f"Results in schema '{ANALYSIS_SCHEMA}' of {db} and as CSV in {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
