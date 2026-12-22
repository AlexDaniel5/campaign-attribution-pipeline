"""Controlled attribution experiments: do the models find the influence that
was put into the data?

The default simulation consistently ranks late-touch models (last touch,
time decay) as the most accurate. That could be a property of the
simulated buying process, or an artefact of how the simulation or the
evaluation is built. Each experiment below changes ONE known aspect of
the true causal process (campaign_attribution.profiles, the "controlled
experiment" knobs) and re-runs the real pipeline (generator, loader, every
dbt attribution model) over several seeds. Each model is scored against
three definitions of the truth (marts.fct_attribution_truth_sensitivity):
leave-one-out, Shapley, and Shapley with the acquisition campaign
necessary. All three come from replays of the simulated journeys
(campaign_attribution.shapley), never from attribution-model logic.

If the evaluation simply favoured some model shapes, the same models would
win everywhere. If it measures what was simulated, the winner should move
with the mechanism: early-touch models when early touches carry the effect,
late-touch models when late touches do.

    python -m campaign_attribution.experiments --seeds 10 --jobs 8

Results: analysis.experiment_summary, analysis.experiment_worlds and
analysis.experiment_positions in the warehouse, and CSVs in
target/analysis/. The README's "Why late-touch models win" section is
written from them.
"""

from __future__ import annotations

import argparse
import dataclasses
import statistics
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import duckdb

from campaign_attribution.analysis import (
    ANALYSIS_SCHEMA,
    OUTPUT_DIR,
    WorldTask,
    _run_worlds,
    _write_table,
)
from campaign_attribution.build_warehouse import configure_logging
from campaign_attribution.profiles import GeneratorConfig

BASELINE_MODEL = "baseline_budget_share"
POSITIONS = ("first", "middle", "last", "only", "after")


@dataclass(frozen=True)
class Experiment:
    name: str
    mechanism: str  # what is true in this world
    expectation: str  # which model family should then do well, if any
    overrides: dict


def experiments() -> list[Experiment]:
    # Every experiment after "default" uses uniform channel lifts: with the
    # channel profiles, strong channels sit late in journeys (they nurture)
    # and weak ones early (they acquire), which mixes position with quality.
    # The position experiments also time conversions at the end of the
    # journey: with "touch" timing the touch that tips a lead over is, by
    # construction, the last one before the opportunity, wherever it sits.
    uniform = {"lift_profile": "uniform"}
    clean = {**uniform, "touch_effect_mode": "persistent", "conversion_timing": "journey_end"}
    return [
        Experiment(
            "default",
            "The project's default world: channel profiles (weak channels acquire, strong "
            "ones nurture); each touch may trigger the next stage, and the opportunity is "
            "created days after the touch that triggered it.",
            "late-touch models",
            {},
        ),
        Experiment(
            "uniform_lifts",
            "As default, with every channel equally strong (no link between a channel's "
            "position and its strength).",
            "late-touch models, by a smaller margin (timing only)",
            uniform,
        ),
        Experiment(
            "journey_end_timing",
            "As uniform_lifts, but opportunities are created after the journey ends, not "
            "right after the touch that caused them.",
            "no positional advantage left: spread-out models",
            {**uniform, "conversion_timing": "journey_end"},
        ),
        Experiment(
            "cumulative",
            "Uniform lifts; touches add up exposure within a stage (restarting after the "
            "MQL); timing as in default.",
            "time-weighted models (post-MQL touches drive the opportunity)",
            {**uniform, "touch_effect_mode": "cumulative"},
        ),
        Experiment(
            "persistent_equal",
            "Uniform lifts; every touch adds lasting exposure towards every stage, all "
            "positions equally effective (independent, additive effects); journey-end timing.",
            "linear (equal credit)",
            clean,
        ),
        Experiment(
            "early_touches",
            "As persistent_equal, but the first touch is 8x as effective as the others.",
            "first touch, U-shaped",
            {**clean, "position_weights": (4.0, 0.5, 0.5)},
        ),
        Experiment(
            "middle_touches",
            "As persistent_equal, but touches between the first and the last are 8x as effective.",
            "linear, W-shaped",
            {**clean, "position_weights": (0.5, 4.0, 0.5)},
        ),
        Experiment(
            "late_touches",
            "As persistent_equal, but the last touch of the journey is 8x as effective.",
            "last touch, time decay",
            {**clean, "position_weights": (0.5, 0.5, 4.0)},
        ),
        Experiment(
            "channel_synergy",
            "As persistent_equal, but a touch is 4x as effective once the lead has been "
            "reached through another channel (an interaction between channels).",
            "models that share credit (Shapley splits an interaction evenly)",
            {**clean, "channel_synergy": 3.0},
        ),
    ]


def experiment_tasks(
    base: GeneratorConfig, n_seeds: int, workdir: Path, only: set[str] | None = None
) -> list[WorldTask]:
    seeds = [base.seed, *[2000 + i for i in range(1, n_seeds)]]
    return [
        WorldTask(
            "experiment",
            e.name,
            {**dataclasses.asdict(base), **e.overrides, "seed": s},
            str(workdir),
        )
        for e in experiments()
        if only is None or e.name in only
        for s in seeds
    ]


def summarise(results: list[dict]) -> tuple[list[tuple], list[tuple], list[tuple]]:
    """(per-world rows, per experiment x metric x basis x model summary,
    positions). Metrics: 'campaign_share' (campaign totals,
    fct_attribution_truth_sensitivity) and 'journey_split' (credit split
    within each journey, fct_attribution_journey_accuracy)."""
    world_rows, scores = [], defaultdict(list)
    winners: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    for r in results:
        name, seed = r["task"].setting, r["seed"]
        rows = [("campaign_share", *row) for row in r["truth_sensitivity"]]
        rows += [
            ("journey_split", basis, model, error, None, rank)
            for basis, model, error, rank in r["journey_accuracy"]
        ]
        candidates = defaultdict(list)
        for metric, basis, model, error, rho, rank in rows:
            world_rows.append(
                (name, seed, r["opportunities"], metric, basis, model, error, rho, rank)
            )
            scores[(name, metric, basis, model)].append((error, rho))
            if model != BASELINE_MODEL:
                candidates[(metric, basis)].append((error, model))
        for key, vals in candidates.items():
            winners[(name, *key)].append(min(vals)[1])
    summary = []
    for (name, metric, basis, model), vals in sorted(scores.items()):
        errors = [v[0] for v in vals]
        rhos = [v[1] for v in vals if v[1] is not None]
        summary.append(
            (
                name,
                metric,
                basis,
                model,
                len(vals),
                statistics.fmean(errors),
                statistics.stdev(errors) if len(errors) > 1 else 0.0,
                statistics.fmean(rhos) if rhos else None,
                winners[(name, metric, basis)].count(model),
            )
        )
    positions = []
    by_exp: dict[str, list[dict]] = defaultdict(list)
    for r in results:
        by_exp[r["task"].setting].append(r["diagnostics"])
    for name, diags in sorted(by_exp.items()):
        for estimand in ("loo", "shapley"):
            shares = []
            for d in diags:
                total = sum(d.get(f"{estimand}_{p}", 0.0) for p in POSITIONS)
                shares.append({p: d.get(f"{estimand}_{p}", 0.0) / total for p in POSITIONS})
            for p in POSITIONS:
                positions.append((name, estimand, p, statistics.fmean(s[p] for s in shares)))
    return world_rows, summary, positions


EXPERIMENT_WORLD_COLUMNS = {
    "experiment": "varchar",
    "seed": "integer",
    "opportunities": "integer",
    "metric": "varchar",
    "truth_basis": "varchar",
    "attribution_model": "varchar",
    "error": "double",
    "rank_correlation": "double",
    "accuracy_rank": "integer",
}
EXPERIMENT_SUMMARY_COLUMNS = {
    "experiment": "varchar",
    "metric": "varchar",
    "truth_basis": "varchar",
    "attribution_model": "varchar",
    "worlds": "integer",
    "mean_error": "double",
    "sd_error": "double",
    "mean_rank_correlation": "double",
    "times_most_accurate": "integer",
}
EXPERIMENT_POSITION_COLUMNS = {
    "experiment": "varchar",
    "estimand": "varchar",
    "position": "varchar",
    "share_of_true_pipeline": "double",
}
EXPERIMENT_DEFINITION_COLUMNS = {
    "experiment": "varchar",
    "mechanism": "varchar",
    "expectation": "varchar",
    "overrides": "varchar",
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default="warehouse.duckdb", help="Warehouse to write results to.")
    parser.add_argument("--seeds", type=int, default=10, help="Worlds per experiment.")
    parser.add_argument("--jobs", type=int, default=4, help="Worlds built in parallel.")
    parser.add_argument("--leads", type=int, default=GeneratorConfig().n_leads)
    parser.add_argument("--only", nargs="+", help="Run only these experiments.")
    parser.add_argument("--workdir", help="Where world databases go (default: a temp dir).")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)
    base = GeneratorConfig(n_leads=args.leads)
    with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
        tasks = experiment_tasks(base, args.seeds, Path(tmp), set(args.only) if args.only else None)
        results = _run_worlds(tasks, args.jobs)
    world_rows, summary, positions = summarise(results)
    definitions = [(e.name, e.mechanism, e.expectation, repr(e.overrides)) for e in experiments()]
    con = duckdb.connect(str(Path(args.db).resolve()))
    try:
        _write_table(con, "experiment_worlds", EXPERIMENT_WORLD_COLUMNS, world_rows)
        _write_table(con, "experiment_summary", EXPERIMENT_SUMMARY_COLUMNS, summary)
        _write_table(con, "experiment_positions", EXPERIMENT_POSITION_COLUMNS, positions)
        _write_table(con, "experiment_definitions", EXPERIMENT_DEFINITION_COLUMNS, definitions)
    finally:
        con.close()
    print(f"Results in schema '{ANALYSIS_SCHEMA}' of {args.db} and as CSV in {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
