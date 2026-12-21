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

Results are written to the ``analysis`` schema of the warehouse (read by
the HTML report) and as CSV files under ``target/analysis/``.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import logging
import random
import tempfile
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from campaign_attribution.build_warehouse import (
    add_generator_args,
    config_from_args,
    configure_logging,
)
from campaign_attribution.extract import render_extract
from campaign_attribution.generator import simulate_world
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


def _campaign_shares(opps: Sequence[OpportunityCredits]) -> dict[int, float]:
    totals: dict[int, float] = defaultdict(float)
    for o in opps:
        for c, w in o.credits.items():
            totals[c] += w * o.amount
    grand = sum(totals.values())
    return {c: v / grand for c, v in totals.items()} if grand else {}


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
    """Percentile bootstrap of campaign pipeline shares for every model.

    Rule-based models: credits per opportunity are fixed by the touches, so
    resampling opportunities captures the sampling uncertainty. Markov: the
    weights are themselves estimated, so each replicate also resamples the
    lead journeys and refits the chain before re-crediting. (Journeys and
    opportunities are resampled independently, a simplification: they share
    leads, which makes the Markov intervals slightly conservative.)
    """
    rng = random.Random(seed)
    rows = con.execute(
        "select attribution_model, opportunity_id, amount_usd, campaign_id, credit "
        "from marts.fct_attribution_credits where attribution_model != 'markov'"
    ).fetchall()
    by_model: dict[str, dict[int, OpportunityCredits]] = defaultdict(dict)
    for model, opp, amount, campaign, credit in rows:
        o = by_model[model].setdefault(opp, OpportunityCredits(float(amount), defaultdict(float)))
        o.credits[campaign] += credit

    touches = con.execute(
        "select opportunity_id, any_value(amount_usd), "
        "list(campaign_id order by touch_rank) "
        "from intermediate.int_opportunity_touches group by opportunity_id"
    ).fetchall()
    journeys = [
        (list(path), bool(conv))
        for path, conv in con.execute(
            "select campaign_path, is_converted from intermediate.int_lead_journeys "
            "order by lead_id"
        ).fetchall()
    ]
    names = dict(
        con.execute("select campaign_id, campaign_name from staging.stg_campaigns").fetchall()
    )

    def markov_opps(weights: dict[int, float], sample: Sequence[tuple]) -> list[OpportunityCredits]:
        return [OpportunityCredits(float(a), _markov_credits(cs, weights)) for _, a, cs in sample]

    point: dict[str, dict[int, float]] = {
        m: _campaign_shares(list(opps.values())) for m, opps in by_model.items()
    }
    point["markov"] = _campaign_shares(markov_opps(removal_effects(journeys).weights, touches))

    samples: dict[str, list[dict[int, float]]] = defaultdict(list)
    t0 = time.perf_counter()
    for _ in range(n_boot):
        idx = [rng.randrange(len(touches)) for _ in touches]
        for model, opps in sorted(by_model.items()):
            ordered = [opps[touches[i][0]] for i in idx if touches[i][0] in opps]
            samples[model].append(_campaign_shares(ordered))
        resampled_journeys = [journeys[rng.randrange(len(journeys))] for _ in journeys]
        weights = removal_effects(resampled_journeys).weights
        samples["markov"].append(_campaign_shares(markov_opps(weights, [touches[i] for i in idx])))
    log.info(
        "bootstrap: %d replicates x %d models in %.1fs",
        n_boot,
        len(samples),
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
                )
            )
    return out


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
}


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


def _build_scenario(db: Path, cfg: GeneratorConfig, dbt_vars: dict) -> None:
    world = simulate_world(cfg)
    con = duckdb.connect(str(db))
    try:
        data = render_extract(world, cfg.as_of)
        data["sim_campaign_ground_truth"] = world.ground_truth
        load_warehouse(con, data, cfg.as_of)
    finally:
        con.close()
    _rerun_attribution(db, cfg, dbt_vars, full=True)


def _rerun_attribution(db: Path, cfg: GeneratorConfig, dbt_vars: dict, full: bool) -> None:
    vars_ = json.dumps({"as_of_date": cfg.as_of.isoformat(), **dbt_vars})
    if full:  # fresh database: seeds, snapshots and models (tests run in the main build)
        steps = [["build", "--exclude-resource-type", "test", "unit_test"]]
    else:  # same raw data, only the attribution inputs change
        # Both attribution inputs depend on excluded_channels: the touches
        # (rule-based models) and the journeys the Markov chain is fitted on.
        steps = [["run", "--select", "int_opportunity_touches+", "int_lead_journeys+"]]
    for step in steps:
        res = run_dbt([*step, "--vars", vars_, "--quiet"], db)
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
# CLI
# ---------------------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Attribution uncertainty and robustness")
    parser.add_argument("analysis", choices=["bootstrap", "robustness", "all"])
    parser.add_argument("--db", default="warehouse.duckdb", help="Warehouse to write results to.")
    parser.add_argument("--replicates", type=int, default=200, help="Bootstrap replicates.")
    parser.add_argument("--bootstrap-seed", type=int, default=0)
    parser.add_argument("--workdir", help="Where scenario databases go (default: a temp dir).")
    add_generator_args(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)

    db = Path(args.db).resolve()
    if args.analysis in {"bootstrap", "all"}:
        con = duckdb.connect(str(db))
        try:
            rows = bootstrap(con, args.replicates, args.bootstrap_seed)
            _write_table(con, "bootstrap_campaign_shares", BOOTSTRAP_COLUMNS, rows)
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
    print(f"Results in schema '{ANALYSIS_SCHEMA}' of {db} and as CSV in {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
