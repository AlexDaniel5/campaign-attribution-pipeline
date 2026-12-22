"""What-if builds: rerun part of the dbt project with different vars.

The dashboard's sensitivity controls (attribution cutoff, a time-decay
half-life outside the precomputed grid, the budget-reallocation
assumptions) do not reimplement any attribution logic in Python. They copy
the warehouse, rerun only the dbt models downstream of the changed var on
the copy, and read the results from there, so every number on screen comes
from the same SQL as production.

Copies are cached under target/whatif/ (or $WHATIF_CACHE_DIR), keyed by
the source warehouse's modification time and the vars, so each scenario is
built once. Only the MAX_CACHED most recently used copies are kept: each is
a full copy of the warehouse.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path
from typing import Any

import duckdb

from campaign_attribution.pipeline import REPO_ROOT, run_dbt_subprocess

# Which models each var feeds; a what-if rebuilds only these (and their
# downstream models, via the trailing +).
VAR_SELECTORS: dict[str, str] = {
    "attribution_cutoff": "int_opportunity_touches+",
    "time_decay_half_life_days": "int_attribution__time_decay+",
    "reallocation_share": "fct_budget_reallocation_scenarios",
    "budget_response_elasticity": "fct_budget_reallocation_scenarios",
}
DEFAULT_CACHE = REPO_ROOT / "target" / "whatif"
MAX_CACHED = 6


def cache_dir_default() -> Path:
    return Path(os.environ.get("WHATIF_CACHE_DIR", DEFAULT_CACHE))


def _evict(cache_dir: Path, keep: int = MAX_CACHED) -> None:
    copies = sorted(cache_dir.glob("*.duckdb"), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in copies[keep:]:
        old.unlink(missing_ok=True)


def _as_of(db: Path) -> str:
    con = duckdb.connect(str(db), read_only=True)
    try:
        value = con.execute("select max(_extract_date) from raw.raw_opportunities").fetchall()[0][0]
    finally:
        con.close()
    if value is None:
        raise ValueError(f"{db} has no loaded extract; run `make warehouse build` first")
    return value.isoformat()


def whatif_warehouse(db: Path, vars_: dict[str, Any], cache_dir: Path | None = None) -> Path:
    """Path of a warehouse copy rebuilt with ``vars_``; built on first use."""
    cache_dir = Path(cache_dir) if cache_dir is not None else cache_dir_default()
    unknown = set(vars_) - set(VAR_SELECTORS)
    if unknown:
        raise ValueError(f"no what-if support for vars {sorted(unknown)}")
    db = Path(db).resolve()
    # Changes may still sit in the write-ahead log (e.g. a pipeline run
    # finished while the dashboard was open): it is part of the state, so it
    # is part of the key and is copied with the file (DuckDB replays it).
    wal = db.with_name(db.name + ".wal")
    wal_state = [wal.stat().st_mtime_ns, wal.stat().st_size] if wal.exists() else None
    key = hashlib.sha256(
        json.dumps([str(db), db.stat().st_mtime_ns, wal_state, sorted(vars_.items())]).encode()
    ).hexdigest()[:16]
    target = cache_dir / f"{key}.duckdb"
    if target.exists():
        target.touch()  # most recently used
        return target
    cache_dir.mkdir(parents=True, exist_ok=True)
    work = cache_dir / f"{key}_work"
    work.mkdir(exist_ok=True)
    try:
        tmp = work / "warehouse.duckdb"
        shutil.copyfile(db, tmp)
        if wal.exists():
            shutil.copyfile(wal, tmp.with_name(tmp.name + ".wal"))
        selectors = sorted({VAR_SELECTORS[v] for v in vars_})
        all_vars = {"as_of_date": _as_of(tmp), **vars_}
        run_dbt_subprocess(
            ["run", "--select", *selectors, "--vars", json.dumps(all_vars)], tmp, work
        )
        con = duckdb.connect(str(tmp))
        try:
            con.execute("CHECKPOINT")  # fold any WAL into the file before publishing it
        finally:
            con.close()
        tmp.replace(target)  # atomic: a half-built copy is never served
    finally:
        shutil.rmtree(work, ignore_errors=True)
    _evict(cache_dir)
    return target
