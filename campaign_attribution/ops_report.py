"""Operational report across pipeline runs.

Every run of ``campaign_attribution.pipeline`` writes its own summary
(target/pipeline_runs/run_*.md). This report answers the questions an
on-call engineer asks of the whole history, from the monitoring schema:

  * how many runs succeeded, warned, failed, and were rolled back;
  * is the data fresh (latest successful extract vs today / the newest delivery);
  * what each delivery contained (new, updated, corrected, stale and
    duplicate member rows; quarantined rows; ignored upstream columns);
  * how row counts moved between successful runs;
  * which checks and dbt nodes fail most often, with the fix hint;
  * how much attribution shares moved between successful runs;
  * whether run durations are drifting;
  * whether incremental state still equals a full refresh (reconciliation).

    python -m campaign_attribution.ops_report --db warehouse.duckdb
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from datetime import date
from pathlib import Path

import duckdb

from campaign_attribution.pipeline import MONITORING_SCHEMA, REPO_ROOT

DEFAULT_OUT = REPO_ROOT / "target" / "pipeline_runs" / "ops_report.md"
FEED_KEYS = ["feed_new", "feed_updates", "feed_corrections", "feed_stale", "feed_duplicates"]
COUNT_KEYS = ["touches", "leads", "opportunities", "snapshot_opportunity_versions"]
# A run is flagged slow when its dbt time exceeds the median of earlier
# successful runs by this factor.
SLOW_FACTOR = 1.5


def _rows(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def _table(headers: list[str], rows: list[list]) -> list[str]:
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in rows]
    return out


def _node(node_id: str) -> str:
    """test.project.not_null_x.ab12cd34ef -> not_null_x"""
    parts = node_id.split(".")
    if len(parts) >= 4 and re.fullmatch(r"[0-9a-f]{10}", parts[-1]):
        parts = parts[:-1]
    return parts[-1] if len(parts) > 1 else node_id


def _n(v) -> str:
    return "" if v is None else f"{v:,.0f}"


def build_report(con: duckdb.DuckDBPyConnection, today: date | None = None) -> str:
    m = MONITORING_SCHEMA
    has = {
        r[0]
        for r in con.execute(
            "select table_name from information_schema.tables where table_schema = ?", [m]
        ).fetchall()
    }
    if "pipeline_runs" not in has:
        return (
            "# Pipeline operations report\n\nNo monitoring data: run the pipeline first "
            "(`make pipeline` or `make scenarios`).\n"
        )
    runs = _rows(con, f"select * from {m}.pipeline_runs order by started_at")
    for r in runs:
        r["metrics"] = json.loads(r["metrics_json"] or "{}")
    lines = ["# Pipeline operations report", ""]
    if not runs:
        return "\n".join([*lines, "No runs recorded yet.", ""])

    # --- outcomes ---------------------------------------------------------
    by_status: dict[str, int] = {}
    for r in runs:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    ok = [r for r in runs if r["status"] in ("success", "warning")]
    built = [r for r in runs if r["status"] != "loaded"]
    rolled = sum(bool(r["rolled_back"]) for r in runs)
    lines += [
        "## Outcomes",
        "",
        f"- **{len(runs)} runs**: "
        + ", ".join(f"{n} {s}" for s, n in sorted(by_status.items()))
        + f"; {rolled} rolled back.",
        f"- Success rate of built runs: {len([r for r in built if r in ok]) / len(built):.0%}"
        if built
        else "- No built runs.",
        f"- Rows loaded: {_n(sum(r['rows_loaded'] or 0 for r in runs))}; quarantined: "
        f"{_n(sum(r['rows_rejected'] or 0 for r in runs))}.",
    ]

    # --- freshness ----------------------------------------------------------
    today = today or date.today()
    newest = max(r["extract_date"] for r in runs)
    last_ok = max((r["extract_date"] for r in ok), default=None)
    lines += ["", "## Freshness", ""]
    if last_ok is None:
        lines.append("- **No successful run yet**: the marts hold no data.")
    else:
        lag = (newest - last_ok).days
        lines.append(
            f"- Marts are current to extract **{last_ok}** "
            f"({(today - last_ok).days} days before {today})."
        )
        if lag > 0:
            lines.append(
                f"- **Behind by {lag} days**: the newest delivery ({newest}) has not been "
                "built successfully. Fix the failure below and re-deliver."
            )
        else:
            lines.append("- The newest delivery is built.")

    # --- per run ------------------------------------------------------------
    lines += ["", "## Runs", ""]
    rows = []
    for r in runs:
        mt = r["metrics"]
        feed = "/".join(_n(mt.get(k)) or "-" for k in FEED_KEYS)
        rows.append(
            [
                r["extract_date"], r["label"],
                r["status"] + (" (rolled back)" if r["rolled_back"] else ""),
                _n(r["rows_loaded"]), _n(r["rows_rejected"]) or "0", feed,
                f"{r['load_seconds'] or 0:.1f}", f"{r['dbt_seconds'] or 0:.1f}",
                r["dbt_failures"], r["warnings"],
            ]
        )  # fmt: skip
    lines += _table(
        ["extract", "label", "status", "rows loaded", "quarantined",
         "feed new/upd/corr/stale/dup", "load s", "dbt s", "dbt failures", "warnings"],
        rows,
    )  # fmt: skip
    ignored = [(r["extract_date"], r["ignored_columns"]) for r in runs]
    ignored = [(d, c) for d, c in ignored if c and c != "{}"]
    if ignored:
        lines += ["", "Upstream columns ignored (schema drift to review):"]
        lines += [f"- {d}: {c}" for d, c in ignored]

    # --- row counts between successful runs ---------------------------------
    if len(ok) > 1:
        lines += ["", "## Row-count changes (successful runs)", ""]
        rows = []
        for prev, cur in zip(ok, ok[1:], strict=False):
            rows.append(
                [cur["extract_date"], cur["label"]]
                + [
                    f"{cur['metrics'].get(k, 0) - prev['metrics'].get(k, 0):+,.0f}"
                    for k in COUNT_KEYS
                ]
            )
        lines += _table(["extract", "label", *COUNT_KEYS], rows)

    # --- failures -----------------------------------------------------------
    if "check_results" in has:
        checks = _rows(
            con,
            f"select check_name, status, count(*) as n from {m}.check_results "
            "where status <> 'pass' group by all order by n desc, check_name",
        )
        if checks:
            lines += ["", "## Data-quality checks not passing", ""]
            lines += _table(["check", "status", "runs"], [list(c.values()) for c in checks])
    if "dbt_node_results" in has:
        nodes = _rows(
            con,
            f"select node_id, count(*) as n, any_value(hint) as hint from {m}.dbt_node_results "
            "where status in ('error', 'fail') group by node_id order by n desc, node_id limit 10",
        )
        if nodes:
            lines += ["", "## Most frequent failures (dbt nodes and loads)", ""]
            lines += _table(
                ["node", "runs", "what to check"],
                [[_node(n["node_id"]), n["n"], n["hint"]] for n in nodes],
            )
    failed = [r for r in runs if r["status"] == "failed"]
    if failed:
        lines += ["", "## Failed runs", ""]
        for r in failed:
            msg = (r["error"] or "").strip().splitlines()[0][:400] if r["error"] else ""
            lines.append(f"- {r['extract_date']} ({r['label']}): {msg or 'see run summary'}")

    # --- attribution drift --------------------------------------------------
    if "attribution_share_history" in has:
        drift = _rows(
            con,
            f"""
            with h as (
                select h.*, r.started_at
                from {m}.attribution_share_history as h
                join {m}.pipeline_runs as r using (run_id)
            ),
            runs as (
                select run_id, started_at, extract_date,
                    lag(run_id) over (order by started_at) as prev_run
                from (select distinct run_id, started_at, extract_date from h)
            )
            select runs.extract_date, cur.attribution_model,
                0.5 * sum(abs(coalesce(cur.pipeline_share, 0) - coalesce(prev.pipeline_share, 0)))
                    as tvd
            from runs
            join h as cur on cur.run_id = runs.run_id
            left join h as prev
                on prev.run_id = runs.prev_run
                and prev.attribution_model = cur.attribution_model
                and prev.campaign_id = cur.campaign_id
            where runs.prev_run is not null
            group by all
            order by runs.extract_date, cur.attribution_model
            """,
        )
        if drift:
            worst = max(drift, key=lambda d: d["tvd"] or 0)
            lines += [
                "",
                "## Attribution drift between successful runs",
                "",
                f"Largest move: **{worst['attribution_model']}** on {worst['extract_date']}, "
                f"{worst['tvd']:.1%} of credit changed campaign (total variation distance; "
                "campaigns entering the share history count as moved).",
                "",
            ]
            latest = [d for d in drift if d["extract_date"] == drift[-1]["extract_date"]]
            lines += _table(
                ["model", f"share moved at {drift[-1]['extract_date']}"],
                [[d["attribution_model"], f"{d['tvd']:.2%}"] for d in latest],
            )

    # --- performance --------------------------------------------------------
    timed = [r for r in ok if r["dbt_seconds"]]
    if len(timed) > 2:
        last = timed[-1]
        base = statistics.median(r["dbt_seconds"] for r in timed[:-1])
        ratio = last["dbt_seconds"] / base if base else 1.0
        verdict = "**slower than usual**" if ratio > SLOW_FACTOR else "within the usual range"
        lines += [
            "",
            "## Performance",
            "",
            f"- Latest successful dbt build: {last['dbt_seconds']:.1f}s vs median "
            f"{base:.1f}s of earlier runs ({ratio:.2f}x), {verdict}.",
        ]

    # --- reconciliation -----------------------------------------------------
    if "reconciliation_results" in has:
        rec = _rows(
            con,
            f"select * from {m}.reconciliation_results "
            f"where checked_at = (select max(checked_at) from {m}.reconciliation_results)",
        )
        if rec:
            bad = [r for r in rec if r["mismatched_rows"]]
            lines += [
                "",
                "## Incremental vs full refresh",
                "",
                f"Last reconciliation {rec[0]['checked_at']:%Y-%m-%d %H:%M} "
                f"(as of {rec[0]['as_of_date']}, {rec[0]['seconds']:.0f}s): "
                + (
                    "**mismatch** in "
                    + ", ".join(f"{r['relation']} ({r['mismatched_rows']} rows)" for r in bad)
                    + ". Run `dbt build --full-refresh` and investigate the incremental logic."
                    if bad
                    else "incremental state equals a full refresh."
                ),
            ]
    return "\n".join([*lines, ""])


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default="warehouse.duckdb")
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args(argv)
    if not Path(args.db).exists():
        raise SystemExit(f"No warehouse at {args.db}; run `make pipeline` first.")
    con = duckdb.connect(args.db, read_only=True)
    try:
        text = build_report(con)
    finally:
        con.close()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text)
    print(text)
    print(f"(written to {out})")


if __name__ == "__main__":
    main()
