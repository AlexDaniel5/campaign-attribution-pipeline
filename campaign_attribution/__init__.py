"""Synthetic CRM simulation, loader, data-driven attribution and pipeline
tooling for the campaign attribution project.

All data produced here is SYNTHETIC. No real company, person, or
account data is used. The simulation is deterministic given a seed so
that dbt tests and pipeline reconciliation are reproducible.
"""

from campaign_attribution.generator import generate_all, simulate_world
from campaign_attribution.loader import (
    RAW_SCHEMA,
    SIMULATION_SCHEMA,
    TABLE_DDL,
    load_extract,
    load_warehouse,
)
from campaign_attribution.profiles import (
    AS_OF_DATE,
    CATEGORIES,
    CHANNEL_PROFILES,
    OPEN_STAGES,
    GeneratorConfig,
)

__all__ = [
    "AS_OF_DATE",
    "CATEGORIES",
    "CHANNEL_PROFILES",
    "OPEN_STAGES",
    "RAW_SCHEMA",
    "SIMULATION_SCHEMA",
    "TABLE_DDL",
    "GeneratorConfig",
    "generate_all",
    "load_extract",
    "load_warehouse",
    "simulate_world",
]
