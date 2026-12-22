"""Synthetic CRM simulation, loader, data-driven attribution and pipeline
tooling for the campaign attribution project.

All data produced here is SYNTHETIC. No real company, person, or
account data is used. The simulation is deterministic given a seed so
that dbt tests and pipeline reconciliation are reproducible.
"""

import os

# numpy's first import sets OPENBLAS_MAIN_FREE and GOTOBLAS_MAIN_FREE and then
# deletes them again. This package is first imported on a dbt worker thread
# (the Markov Python model) while other threads read os.environ, and a key
# deleted under them raises KeyError there: an intermittent dbt failure in
# whichever model was reading. Setting them first, to numpy's own value,
# makes numpy leave the environment alone.
for _key in ("OPENBLAS_MAIN_FREE", "GOTOBLAS_MAIN_FREE"):
    os.environ.setdefault(_key, "1")

from campaign_attribution.generator import generate_all, simulate_world  # noqa: E402
from campaign_attribution.loader import (  # noqa: E402
    RAW_SCHEMA,
    SIMULATION_SCHEMA,
    TABLE_DDL,
    load_extract,
    load_warehouse,
)
from campaign_attribution.profiles import (  # noqa: E402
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
