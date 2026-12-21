"""Load CRM extracts into the DuckDB warehouse (``raw`` schema).

Raw tables mirror Salesforce / Marketo exports plus two load-metadata
columns stamped by the loader:

  _extract_date  business date of the extract the row came from
  _loaded_at     wall-clock UTC time the row was loaded (used by
                 ``dbt source freshness``)

Full-state objects (campaigns, leads, contacts, opportunities) are
replaced on every load, like a full Salesforce sync. campaign_members is
an append-only change feed: each load appends the row versions delivered
since the previous extract, so the warehouse accumulates late arrivals,
status updates and duplicate deliveries for the incremental model to
deduplicate.

Rows are written to CSV landing files and bulk-loaded with COPY, which is
two orders of magnitude faster than row-by-row inserts.
"""

from __future__ import annotations

import csv
import logging
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

log = logging.getLogger(__name__)

RAW_SCHEMA = "raw"
SIMULATION_SCHEMA = "simulation"
APPEND_ONLY_TABLES = frozenset({"raw_campaign_members"})

# Column order matters: it must match the CSV files written below.
TABLE_DDL: dict[str, str] = {
    "raw_campaigns": """
        campaign_id         INTEGER,
        campaign_name       VARCHAR,
        channel             VARCHAR,
        campaign_type       VARCHAR,
        start_date          DATE,
        end_date            DATE,
        budget_usd          DOUBLE,
        is_active           BOOLEAN,
        last_modified_date  DATE
    """,
    "raw_leads": """
        lead_id               INTEGER,
        first_name            VARCHAR,
        last_name             VARCHAR,
        email                 VARCHAR,
        company               VARCHAR,
        title                 VARCHAR,
        lead_source           VARCHAR,
        company_segment       VARCHAR,
        created_date          DATE,
        lead_status           VARCHAR,
        is_mql                BOOLEAN,
        mql_date              DATE,
        is_converted          BOOLEAN,
        converted_date        DATE,
        converted_contact_id  INTEGER
    """,
    "raw_contacts": """
        contact_id    INTEGER,
        lead_id       INTEGER,
        first_name    VARCHAR,
        last_name     VARCHAR,
        email         VARCHAR,
        company       VARCHAR,
        title         VARCHAR,
        created_date  DATE
    """,
    "raw_campaign_members": """
        campaign_member_id  INTEGER,
        campaign_id         INTEGER,
        lead_id             INTEGER,
        member_status       VARCHAR,
        touch_date          DATE,
        created_date        DATE,
        last_modified_date  DATE
    """,
    "raw_opportunities": """
        opportunity_id      INTEGER,
        contact_id          INTEGER,
        opportunity_name    VARCHAR,
        created_date        DATE,
        stage               VARCHAR,
        amount_usd          DOUBLE,
        close_date          DATE,
        is_closed           BOOLEAN,
        is_won              BOOLEAN,
        last_modified_date  DATE
    """,
}

SIMULATION_DDL: dict[str, str] = {
    "sim_campaign_ground_truth": """
        campaign_id                       INTEGER,
        true_lift                         DOUBLE,
        touched_leads                     INTEGER,
        true_incremental_opportunities    DOUBLE,
        true_incremental_pipeline_usd     DOUBLE,
        true_incremental_won_revenue_usd  DOUBLE
    """,
}

METADATA_DDL = """,
        _extract_date  DATE,
        _loaded_at     TIMESTAMP"""


def _columns(ddl: str) -> list[str]:
    return [line.strip().split()[0] for line in ddl.strip().splitlines() if line.strip()]


def _csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return value


def _copy_rows(
    con: duckdb.DuckDBPyConnection,
    fqtn: str,
    cols: list[str],
    rows: list[dict[str, Any]],
    extra: list[Any],
    landing_dir: Path,
) -> None:
    path = landing_dir / f"{fqtn.replace('.', '__')}.csv"
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        for row in rows:
            writer.writerow([_csv_value(row[c]) for c in cols] + extra)
    target_cols = ", ".join(cols + (["_extract_date", "_loaded_at"] if extra else []))
    con.execute(
        f"COPY {fqtn} ({target_cols}) FROM '{path.as_posix()}' "
        "(FORMAT csv, HEADER false, NULLSTR '')"
    )


def create_schema(con: duckdb.DuckDBPyConnection, *, replace: bool = False) -> None:
    """Create the raw and simulation schemas and tables (drop first if replace)."""
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {SIMULATION_SCHEMA}")
    for schema, ddls, meta in (
        (RAW_SCHEMA, TABLE_DDL, METADATA_DDL),
        (SIMULATION_SCHEMA, SIMULATION_DDL, ""),
    ):
        for table, ddl in ddls.items():
            if replace:
                con.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
            con.execute(f"CREATE TABLE IF NOT EXISTS {schema}.{table} ({ddl}{meta})")


def load_extract(
    con: duckdb.DuckDBPyConnection,
    data: dict[str, list[dict[str, Any]]],
    extract_date: date,
    *,
    landing_dir: Path | None = None,
) -> dict[str, int]:
    """Load one extract: replace full-state tables, append the member feed.

    ``data`` may also contain simulation tables (``sim_*``), which replace
    their counterparts in the simulation schema. Returns rows loaded per table.
    """
    create_schema(con)
    loaded_at = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    counts: dict[str, int] = {}
    with tempfile.TemporaryDirectory(prefix="crm_landing_") as tmp:
        landing = landing_dir or Path(tmp)
        landing.mkdir(parents=True, exist_ok=True)
        con.execute("BEGIN TRANSACTION")
        try:
            for table, rows in data.items():
                if table in TABLE_DDL:
                    fqtn, cols, extra = (
                        f"{RAW_SCHEMA}.{table}",
                        _columns(TABLE_DDL[table]),
                        [extract_date.isoformat(), loaded_at.isoformat(sep=" ")],
                    )
                    if table not in APPEND_ONLY_TABLES:
                        con.execute(f"DELETE FROM {fqtn}")
                elif table in SIMULATION_DDL:
                    fqtn, cols, extra = (
                        f"{SIMULATION_SCHEMA}.{table}",
                        _columns(SIMULATION_DDL[table]),
                        [],
                    )
                    con.execute(f"DELETE FROM {fqtn}")
                else:
                    raise KeyError(f"unknown table in extract: {table}")
                if rows:
                    _copy_rows(con, fqtn, cols, rows, extra, landing)
                counts[table] = len(rows)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    log.info(
        "loaded extract %s: %s",
        extract_date,
        ", ".join(f"{t}={n}" for t, n in counts.items()),
    )
    return counts


def load_warehouse(
    con: duckdb.DuckDBPyConnection,
    data: dict[str, list[dict[str, Any]]],
    extract_date: date | None = None,
) -> dict[str, int]:
    """Rebuild the raw schema from scratch with a single extract."""
    from campaign_attribution.profiles import AS_OF_DATE

    create_schema(con, replace=True)
    return load_extract(con, data, extract_date or AS_OF_DATE)
