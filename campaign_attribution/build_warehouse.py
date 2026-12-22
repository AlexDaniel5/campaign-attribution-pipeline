"""CLI: simulate the CRM and load one snapshot extract into DuckDB.

Usage:
    python -m campaign_attribution.build_warehouse --db warehouse.duckdb --seed 42
    python -m campaign_attribution.build_warehouse --leads 100000 --campaigns 60
    python -m campaign_attribution.build_warehouse --clean   # no data-quality issues

For a sequence of extracts with dbt runs in between (incremental models,
snapshots, monitoring), use ``python -m campaign_attribution.pipeline``.
"""

from __future__ import annotations

import argparse
import dataclasses
import logging
import os
import time

import duckdb

from campaign_attribution.extract import render_extract
from campaign_attribution.generator import simulate_world, simulation_tables
from campaign_attribution.loader import load_warehouse
from campaign_attribution.profiles import TOUCH_EFFECT_MODES, GeneratorConfig

log = logging.getLogger("campaign_attribution")

QUALITY_KNOBS = (
    "tracking_loss_rate",
    "late_arrival_rate",
    "duplicate_delivery_rate",
    "missing_lead_source_rate",
    "dirty_channel_label_rate",
)


def add_generator_args(parser: argparse.ArgumentParser) -> None:
    """Generator options shared by the warehouse and pipeline CLIs."""
    defaults = GeneratorConfig()
    parser.add_argument("--seed", type=int, default=defaults.seed, help="Random seed.")
    parser.add_argument("--leads", type=int, default=defaults.n_leads, help="Number of leads.")
    parser.add_argument(
        "--campaigns", type=int, default=defaults.n_campaigns, help="Number of campaigns (>= 8)."
    )
    for knob in QUALITY_KNOBS:
        parser.add_argument(
            f"--{knob.replace('_', '-')}",
            type=float,
            default=getattr(defaults, knob),
            help=f"Data-quality knob (default {getattr(defaults, knob)}).",
        )
    parser.add_argument(
        "--touch-effect-mode",
        choices=TOUCH_EFFECT_MODES,
        default=defaults.touch_effect_mode,
        help="How touches combine to move a lead through the funnel (see profiles.py).",
    )
    parser.add_argument(
        "--sales-cycle-multiplier",
        type=float,
        default=defaults.sales_cycle_multiplier,
        help="Scale opportunity sales-cycle lengths.",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Disable every data-quality imperfection (overrides the knobs above).",
    )


def config_from_args(args: argparse.Namespace) -> GeneratorConfig:
    quality = {k: 0.0 if args.clean else getattr(args, k) for k in QUALITY_KNOBS}
    return GeneratorConfig(
        seed=args.seed,
        n_leads=args.leads,
        n_campaigns=args.campaigns,
        touch_effect_mode=getattr(args, "touch_effect_mode", "independent"),
        sales_cycle_multiplier=getattr(args, "sales_cycle_multiplier", 1.0),
        **quality,
    )


def configure_logging(verbose: bool = False) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulate the synthetic CRM and load the snapshot into DuckDB (raw schema)."
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("DUCKDB_PATH", "warehouse.duckdb"),
        help="DuckDB database file to create/populate.",
    )
    add_generator_args(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    configure_logging(args.verbose)

    cfg = config_from_args(args)
    log.info("simulating: %s", dataclasses.asdict(cfg))
    started = time.perf_counter()
    world = simulate_world(cfg)
    data = render_extract(world, cfg.as_of)
    data.update(simulation_tables(world))
    log.info("simulation finished in %.1fs", time.perf_counter() - started)

    con = duckdb.connect(args.db)
    try:
        counts = load_warehouse(con, data, cfg.as_of)
    finally:
        con.close()

    print(f"Loaded synthetic CRM data into {args.db} (schema: raw, as of {cfg.as_of})")
    for table, n in counts.items():
        print(f"  {table:<28} {n:>8} rows")
    print("NOTE: all data is synthetic; no real company data is used.")


if __name__ == "__main__":
    main()
