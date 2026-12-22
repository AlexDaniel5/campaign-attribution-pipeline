"""Load CRM extracts into the DuckDB warehouse (``raw`` schema).

Raw tables mirror Salesforce / Marketo exports plus three load-metadata
columns stamped by the loader:

  _extract_date  business date of the extract the row came from
  _loaded_at     time the row was loaded (the incremental watermark of
                 int_campaign_touches and the field ``dbt source freshness``
                 checks). Wall-clock UTC by default; the pipeline passes a
                 simulated clock so scenarios are deterministic.
  _load_id       id of the load (the pipeline run id): a failed run's rows
                 can be removed exactly.
  _load_row      position of the row in the delivered file. The CRM's
                 last_modified_date is a DATE, so two versions of a member
                 changed on the same day tie on it; the feed lists changes
                 in the order they happened, so the later row wins
                 (int_campaign_touches). Without it the winner of a
                 same-day tie was undefined.

Full-state objects (campaigns, leads, contacts, opportunities) are
replaced on every load, like a full Salesforce sync, except when the
incoming extract is OLDER than the one already loaded (an out-of-order
delivery): the stale snapshot is skipped so it cannot roll the CRM state
back. campaign_members is an append-only change feed: every load appends
the row versions it delivers, whatever their business date.

Every load is validated before anything is written:

  * schema drift: a missing column fails the load with a message naming
    the missing and the unexpected columns (a likely rename); an extra
    column is ignored and reported, so an additive upstream change does
    not break ingestion;
  * row validation: rows with a NULL primary key or a value that does not
    parse as the column's type are quarantined in raw.raw_rejected_rows
    with the reason. If more than ``max_reject_share`` of a table's rows
    are rejected the whole load fails: that is a broken file, not a few
    bad records;
  * truncation: a full-state extract that would delete more than
    ``max_deleted_share`` of the rows already loaded (records missing from
    the new export) fails the load. CRM objects are rarely deleted in bulk;
    a file that suddenly lacks a large share of them is a truncated or
    filtered export, and replacing the table with it would silently drop
    that part of the funnel. An empty file is the extreme case.

Rows are written to CSV landing files; DuckDB reads each file, checks
every value with TRY_CAST, and inserts the valid rows in bulk (two orders
of magnitude faster than row inserts, and several times faster than
validating in Python). The whole load is one transaction: it applies
completely or not at all.

A table can also arrive as a ``LandedFile`` already in the landing format
(``LandingWriter``), written row by row by a producer that never holds
the extract in memory (campaign_attribution.extract.stream_extract). The
same validation, quarantine and guards apply.
"""

from __future__ import annotations

import csv
import json
import logging
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

log = logging.getLogger(__name__)

RAW_SCHEMA = "raw"
SIMULATION_SCHEMA = "simulation"
APPEND_ONLY_TABLES = frozenset({"raw_campaign_members"})
REJECTED_TABLE = "raw_rejected_rows"
DEFAULT_MAX_REJECT_SHARE = 0.05
DEFAULT_MAX_DELETED_SHARE = 0.10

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

PRIMARY_KEYS: dict[str, str] = {
    "raw_campaigns": "campaign_id",
    "raw_leads": "lead_id",
    "raw_contacts": "contact_id",
    "raw_campaign_members": "campaign_member_id",
    "raw_opportunities": "opportunity_id",
}

SIMULATION_DDL: dict[str, str] = {
    "sim_campaign_ground_truth": """
        campaign_id                       INTEGER,
        true_lift                         DOUBLE,
        touched_leads                     INTEGER,
        true_incremental_opportunities    DOUBLE,
        true_incremental_pipeline_usd     DOUBLE,
        true_incremental_won_revenue_usd  DOUBLE,
        shapley_pipeline_usd              DOUBLE,
        shapley_pipeline_acquisition_gated_usd DOUBLE
    """,
    "sim_opportunity_truth": """
        opportunity_id                          INTEGER,
        campaign_id                             INTEGER,
        shapley_pipeline_usd                    DOUBLE,
        shapley_pipeline_acquisition_gated_usd  DOUBLE
    """,
}

METADATA_COLUMNS = {
    "_extract_date": "DATE",
    "_loaded_at": "TIMESTAMP",
    "_load_id": "VARCHAR",
    "_load_row": "BIGINT",
}
REJECTED_DDL = """
    table_name     VARCHAR,
    reason         VARCHAR,
    record_json    VARCHAR,
    _extract_date  DATE,
    _loaded_at     TIMESTAMP,
    _load_id       VARCHAR,
    _load_row      BIGINT
"""


class LoadError(ValueError):
    """An extract cannot be loaded; the message says what to fix."""


class SchemaDriftError(LoadError):
    """An extract's columns no longer match the expected raw schema."""


class RejectThresholdError(LoadError):
    """Too many rows of a table failed validation."""


class TruncatedExtractError(LoadError):
    """A full-state extract lacks too many of the rows already loaded."""


@dataclass(frozen=True)
class LandedFile:
    """A table already written in the landing format by ``LandingWriter``:
    no header, the row's position, then the table's columns in TABLE_DDL
    order; '' is NULL."""

    path: Path
    rows: int


class LandingWriter:
    """Write one table's rows to a landing file as they are produced.

    with LandingWriter(path, "raw_leads") as w:
        for row in rows:
            w.write(row)
    landed = w.landed
    """

    def __init__(self, path: Path, table: str) -> None:
        self.path = path
        self.names = column_names(table)
        self._fh = path.open("w", newline="")
        # "\n" line endings: read_csv then accepts newlines inside quoted values.
        self._writer = csv.writer(self._fh, lineterminator="\n")
        self.rows = 0

    def write(self, row: dict[str, Any]) -> None:
        # Only the table's columns are written: a missing one lands as NULL
        # and an extra one is dropped. Schema drift is detected and reported
        # before landing (load_extract), not here.
        self._writer.writerow([self.rows, *[row.get(c) for c in self.names]])
        self.rows += 1

    def close(self) -> None:
        self._fh.close()

    @property
    def landed(self) -> LandedFile:
        return LandedFile(self.path, self.rows)

    def __enter__(self) -> LandingWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


@dataclass
class LoadResult:
    load_id: str
    extract_date: date
    loaded_at: datetime
    rows_loaded: dict[str, int] = field(default_factory=dict)
    rows_rejected: dict[str, int] = field(default_factory=dict)
    reject_reasons: dict[str, int] = field(default_factory=dict)
    ignored_columns: dict[str, list[str]] = field(default_factory=dict)
    stale_tables_skipped: list[str] = field(default_factory=list)


def _columns(ddl: str) -> list[tuple[str, str]]:
    out = []
    for line in ddl.strip().splitlines():
        parts = line.strip().rstrip(",").split()
        if parts:
            out.append((parts[0], parts[1]))
    return out


def column_names(table: str) -> list[str]:
    return [c for c, _ in _columns(TABLE_DDL[table])]


# --- value validation ------------------------------------------------------
#
# Values are validated by DuckDB, not row by row in Python: each table is
# landed as a CSV with a row number, read back as VARCHAR with read_csv,
# and TRY_CAST to the column types. A row with a NULL primary key or
# a value that does not cast is quarantined with the first failing column
# as the reason. This replaced per-value checks in Python, which were ~95%
# of load time (docs/benchmarks/RESULTS.md).


def _reject_reason_sql(cols: list[tuple[str, str]], pk: str | None) -> str:
    cases = []
    if pk is not None:
        cases.append(f"WHEN {pk} IS NULL THEN '{pk} is NULL'")
    for name, typ in cols:
        if typ == "INTEGER":
            # TRY_CAST('2.7' AS INTEGER) rounds to 3: an id must not change silently.
            cases.append(
                f"WHEN {name} IS NOT NULL AND NOT regexp_full_match(trim({name}), "
                f"'-?[0-9]+(\\.0*)?') THEN '{name}: ' || {name} || ' is not a valid INTEGER'"
            )
        if typ != "VARCHAR":
            cases.append(
                f"WHEN {name} IS NOT NULL AND TRY_CAST({name} AS {typ}) IS NULL "
                f"THEN '{name}: ' || {name} || ' is not a valid {typ}'"
            )
    return f"CASE {' '.join(cases)} END" if cases else "NULL::VARCHAR"


def _csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return value


def _json_default(value: Any) -> str:
    return value.isoformat() if isinstance(value, date) else str(value)


def _validate_columns(table: str, rows: list[dict[str, Any]], expected: list[str]) -> list[str]:
    """Raise SchemaDriftError for missing columns; return extra columns."""
    if not rows:
        return []
    incoming: set[str] = set()
    for row in rows[:1000]:  # files are rectangular; sample the head
        incoming.update(row)
    missing = [c for c in expected if c not in incoming]
    extra = sorted(incoming - set(expected))
    if missing:
        hint = (
            f" Unexpected columns {extra} may be renames of the missing ones: map them in the"
            " extract job or update TABLE_DDL in campaign_attribution/loader.py and the dbt"
            " source/staging model together."
            if extra
            else " The upstream export dropped them; check the CRM export definition."
        )
        raise SchemaDriftError(f"{table}: missing required columns {missing}.{hint}")
    return extra


def _land(
    con: duckdb.DuckDBPyConnection,
    table: str,
    rows: list[dict[str, Any]] | LandedFile,
    cols: list[tuple[str, str]],
    path: Path,
) -> tuple[str, list[tuple[str, int, dict[str, Any]]]]:
    """Land ``rows`` as a CSV (streamed: no second in-memory copy of the
    extract) and return a query over it, all VARCHAR plus a reject reason
    per row, and the rejected rows with their reason. The query reads the
    file directly, so nothing is materialised in DuckDB either. Rejected
    rows come back as (reason, position in the file, row)."""
    names = [c for c, _ in cols]
    if isinstance(rows, LandedFile):
        path = rows.path
    else:
        with LandingWriter(path, table) as writer:
            for row in rows:
                writer.write(row)
    columns = ", ".join(f"'{c}': 'VARCHAR'" for c in ["_row", *names])
    reason = _reject_reason_sql(cols, PRIMARY_KEYS.get(table))
    landed = (
        f"(SELECT *, {reason} AS _reject_reason FROM read_csv('{path.as_posix()}', "
        f"columns = {{{columns}}}, header = false, nullstr = '', quote = '\"', "
        "escape = '\"', auto_detect = false))"
    )
    found = con.execute(
        f"SELECT _row, _reject_reason, {', '.join(names)} FROM {landed} "
        "WHERE _reject_reason IS NOT NULL ORDER BY _row"
    ).fetchall()
    if isinstance(rows, LandedFile):  # the record as delivered: text values
        rejected = [
            (why, int(i), dict(zip(names, values, strict=True))) for i, why, *values in found
        ]
    else:
        rejected = [(why, int(i), rows[int(i)]) for i, why, *_ in found]
    return landed, rejected


def _insert_valid(
    con: duckdb.DuckDBPyConnection,
    fqtn: str,
    landed: str,
    cols: list[tuple[str, str]],
    meta: list[str],
) -> int:
    """Insert the valid rows of ``landed``, cast to the column types, in file
    order (DuckDB preserves insertion order)."""
    names = [c for c, _ in cols]
    casts = ", ".join(c if t == "VARCHAR" else f"CAST({c} AS {t})" for c, t in cols)
    before = con.execute(f"SELECT count(*) FROM {fqtn}").fetchall()[0][0]
    con.execute(
        f"INSERT INTO {fqtn} ({', '.join(names + list(METADATA_COLUMNS))}) "
        f"SELECT {casts}, ?::DATE, ?::TIMESTAMP, ?, CAST(_row AS BIGINT) "
        f"FROM {landed} WHERE _reject_reason IS NULL",
        meta,
    )
    return int(con.execute(f"SELECT count(*) FROM {fqtn}").fetchall()[0][0] - before)


def _check_deletions(
    con: duckdb.DuckDBPyConnection, table: str, fqtn: str, landed: str, max_share: float
) -> None:
    """Refuse a full-state extract that lacks too many already-loaded rows."""
    pk = PRIMARY_KEYS[table]
    loaded, missing = con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE {pk} NOT IN ("
        f"SELECT CAST({pk} AS INTEGER) FROM {landed} WHERE _reject_reason IS NULL)) FROM {fqtn}"
    ).fetchall()[0]
    if loaded and missing / loaded > max_share:
        if missing == loaded:
            what = "the extract is empty (or every row was rejected)"
        else:
            what = f"{missing:,} of the {loaded:,} rows already loaded are missing from it"
        raise TruncatedExtractError(
            f"{table}: {what} ({missing / loaded:.0%}, limit {max_share:.0%}). A full-state "
            "export that drops that much is almost always truncated or filtered, so it is "
            "refused and nothing was written; re-deliver the complete file (or, for a real "
            "bulk deletion, load it with a higher max_deleted_share)."
        )


# --- schema management -----------------------------------------------------


def create_schema(con: duckdb.DuckDBPyConnection, *, replace: bool = False) -> None:
    """Create (or migrate) the raw and simulation schemas and tables."""
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {SIMULATION_SCHEMA}")
    meta = "".join(f",\n        {c} {t}" for c, t in METADATA_COLUMNS.items())
    for table, ddl in TABLE_DDL.items():
        fqtn = f"{RAW_SCHEMA}.{table}"
        if replace:
            con.execute(f"DROP TABLE IF EXISTS {fqtn}")
        con.execute(f"CREATE TABLE IF NOT EXISTS {fqtn} ({ddl}{meta})")
        # Forward-migrate warehouses created by older versions of the loader.
        for col, typ in METADATA_COLUMNS.items():
            con.execute(f"ALTER TABLE {fqtn} ADD COLUMN IF NOT EXISTS {col} {typ}")
    for table, ddl in SIMULATION_DDL.items():
        if replace:
            con.execute(f"DROP TABLE IF EXISTS {SIMULATION_SCHEMA}.{table}")
        con.execute(f"CREATE TABLE IF NOT EXISTS {SIMULATION_SCHEMA}.{table} ({ddl})")
        for col, typ in _columns(ddl):  # forward-migrate older warehouses
            con.execute(
                f"ALTER TABLE {SIMULATION_SCHEMA}.{table} ADD COLUMN IF NOT EXISTS {col} {typ}"
            )
    if replace:
        con.execute(f"DROP TABLE IF EXISTS {RAW_SCHEMA}.{REJECTED_TABLE}")
    con.execute(f"CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{REJECTED_TABLE} ({REJECTED_DDL})")
    con.execute(
        f"ALTER TABLE {RAW_SCHEMA}.{REJECTED_TABLE} ADD COLUMN IF NOT EXISTS _load_row BIGINT"
    )


# --- loading ---------------------------------------------------------------


def _copy_file(con, fqtn: str, cols: list[str], path: Path) -> None:
    con.execute(
        f"COPY {fqtn} ({', '.join(cols)}) FROM '{path.as_posix()}' "
        "(FORMAT csv, HEADER false, NULLSTR '')"
    )


def _copy(con, fqtn: str, cols: list[str], rows: list[list[Any]], landing: Path) -> None:
    path = landing / f"{fqtn.replace('.', '__')}.csv"
    with path.open("w", newline="") as fh:
        csv.writer(fh, lineterminator="\n").writerows(rows)
    _copy_file(con, fqtn, cols, path)


def _load_simulation_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    rows: list[dict[str, Any]] | LandedFile,
    landing: Path,
    result: LoadResult,
) -> None:
    """Replace a simulation-only table (ground truth: no validation needed)."""
    if isinstance(rows, LandedFile):
        raise TypeError(f"{table}: simulation tables are passed as rows, not landed files")
    cols = _columns(SIMULATION_DDL[table])
    fqtn = f"{SIMULATION_SCHEMA}.{table}"
    con.execute(f"DELETE FROM {fqtn}")
    valid = [[_csv_value(r[c]) for c, _ in cols] for r in rows]
    if valid:
        _copy(con, fqtn, [c for c, _ in cols], valid, landing)
    result.rows_loaded[table] = len(valid)


def _load_crm_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    rows: list[dict[str, Any]] | LandedFile,
    extract_date: date,
    meta: list[str],
    landing: Path,
    result: LoadResult,
    *,
    max_reject_share: float,
    max_deleted_share: float,
) -> None:
    """Validate one CRM table, quarantine bad rows, then replace (full-state)
    or append (member feed). Runs inside load_extract's transaction."""
    fqtn = f"{RAW_SCHEMA}.{table}"
    cols = _columns(TABLE_DDL[table])
    names = [c for c, _ in cols]
    # A LandedFile is written in the expected columns by construction.
    extra = [] if isinstance(rows, LandedFile) else _validate_columns(table, rows, names)
    if extra:
        result.ignored_columns[table] = extra
        log.warning("%s: ignoring new upstream columns %s", table, extra)

    full_state = table not in APPEND_ONLY_TABLES
    if full_state:
        loaded = con.execute(f"SELECT max(_extract_date) FROM {fqtn}").fetchall()[0][0]
        if loaded is not None and extract_date < loaded:
            log.warning(
                "%s: extract %s is older than the loaded %s; keeping the newer state",
                table,
                extract_date,
                loaded,
            )
            result.stale_tables_skipped.append(table)
            return

    csv_path = landing / f"{fqtn.replace('.', '__')}.csv"
    staged, rejected = _land(con, table, rows, cols, csv_path)
    n_rows = rows.rows if isinstance(rows, LandedFile) else len(rows)
    if n_rows and len(rejected) / n_rows > max_reject_share:
        examples = "; ".join(r for r, _, _ in rejected[:3])
        raise RejectThresholdError(
            f"{table}: {len(rejected)} of {n_rows} rows failed validation "
            f"(limit {max_reject_share:.0%}), e.g. {examples}. The file is probably "
            "malformed or a column changed type upstream; fix the export and "
            "re-deliver it."
        )
    if full_state:
        _check_deletions(con, table, fqtn, staged, max_deleted_share)
        con.execute(f"DELETE FROM {fqtn}")
    written = _insert_valid(con, fqtn, staged, cols, meta)
    if rejected:
        _copy(
            con,
            f"{RAW_SCHEMA}.{REJECTED_TABLE}",
            ["table_name", "reason", "record_json", *METADATA_COLUMNS],
            [
                [table, reason, json.dumps(row, default=_json_default), *meta, i]
                for reason, i, row in rejected
            ],
            landing,
        )
        for reason, _, _ in rejected:
            key = f"{table}: {reason.split(':')[0]}"
            result.reject_reasons[key] = result.reject_reasons.get(key, 0) + 1
        log.warning("%s: quarantined %d invalid rows", table, len(rejected))
    result.rows_loaded[table] = written
    result.rows_rejected[table] = len(rejected)


def load_extract(
    con: duckdb.DuckDBPyConnection,
    data: Mapping[str, list[dict[str, Any]] | LandedFile],
    extract_date: date,
    *,
    loaded_at: datetime | None = None,
    load_id: str | None = None,
    landing_dir: Path | None = None,
    max_reject_share: float = DEFAULT_MAX_REJECT_SHARE,
    max_deleted_share: float = DEFAULT_MAX_DELETED_SHARE,
) -> LoadResult:
    """Validate and load one extract in a single transaction.

    Full-state tables are replaced (unless the extract is older than the
    loaded one), the member feed is appended, ``sim_*`` tables replace their
    simulation-schema counterparts. Raises LoadError subclasses with an
    actionable message; nothing is written in that case.
    """
    create_schema(con)
    result = LoadResult(
        load_id=load_id or uuid.uuid4().hex[:12],
        extract_date=extract_date,
        loaded_at=(loaded_at or datetime.now(UTC)).replace(tzinfo=None, microsecond=0),
    )
    # _loaded_at is the incremental watermark of int_campaign_touches, so it
    # must only move forward: a load stamped earlier than one already in the
    # feed (mixed clocks, a skewed host) would be skipped by the next
    # incremental run. Such a stamp is moved to just after the newest load.
    newest = con.execute(
        f"SELECT max(_loaded_at) FROM {RAW_SCHEMA}.{next(iter(APPEND_ONLY_TABLES))}"
    ).fetchall()[0][0]
    if newest is not None and result.loaded_at <= newest:
        log.warning(
            "load time %s is not after the newest load (%s); stamping %s instead so the "
            "incremental watermark keeps moving forward",
            result.loaded_at,
            newest,
            newest + timedelta(seconds=1),
        )
        result.loaded_at = newest + timedelta(seconds=1)
    meta = [extract_date.isoformat(), result.loaded_at.isoformat(sep=" "), result.load_id]
    for table in data:
        if table not in TABLE_DDL and table not in SIMULATION_DDL:
            raise KeyError(f"unknown table in extract: {table}")

    with tempfile.TemporaryDirectory(prefix="crm_landing_") as tmp:
        landing = landing_dir or Path(tmp)
        landing.mkdir(parents=True, exist_ok=True)
        con.execute("BEGIN TRANSACTION")
        try:
            for table, rows in data.items():
                if table in SIMULATION_DDL:
                    _load_simulation_table(con, table, rows, landing, result)
                else:
                    _load_crm_table(
                        con, table, rows, extract_date, meta, landing, result,
                        max_reject_share=max_reject_share, max_deleted_share=max_deleted_share,
                    )  # fmt: skip
            con.execute("COMMIT")
        except duckdb.Error as err:
            con.execute("ROLLBACK")
            raise LoadError(
                f"the database rejected the extract ({type(err).__name__}: {err}). Nothing "
                "was written; check the file for encoding or structural problems."
            ) from err
        except Exception:
            con.execute("ROLLBACK")
            raise
    log.info(
        "loaded extract %s (load %s): %s",
        extract_date,
        result.load_id,
        ", ".join(f"{t}={n}" for t, n in result.rows_loaded.items()),
    )
    return result


def load_warehouse(
    con: duckdb.DuckDBPyConnection,
    data: Mapping[str, list[dict[str, Any]] | LandedFile],
    extract_date: date | None = None,
) -> dict[str, int]:
    """Rebuild the raw schema from scratch with a single extract."""
    from campaign_attribution.profiles import AS_OF_DATE

    create_schema(con, replace=True)
    return load_extract(con, data, extract_date or AS_OF_DATE).rows_loaded
