"""Static HTML attribution report built from the warehouse.

    python -m campaign_attribution.report --db warehouse.duckdb

writes ``target/report/attribution_report.html``: one self-contained file
(inline SVG, no JavaScript libraries, no network) that opens in any
browser. It reads the dbt marts and, when present, the ``analysis`` schema
written by ``campaign_attribution.analysis`` (bootstrap intervals and
robustness scenarios); sections whose inputs are missing are skipped.

Every chart has a hover tooltip on each mark and a table view underneath,
and the page follows the OS light/dark setting.
"""

from __future__ import annotations

import argparse
import html
import logging
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import duckdb

from campaign_attribution.analysis import MIN_DEALS_FOR_INTERVAL
from campaign_attribution.build_warehouse import configure_logging
from campaign_attribution.pipeline import REPO_ROOT

log = logging.getLogger("campaign_attribution.report")

MODEL_LABELS = {
    "first_touch": "First touch",
    "last_touch": "Last touch",
    "linear": "Linear",
    "time_decay": "Time decay",
    "u_shaped": "U-shaped",
    "w_shaped": "W-shaped",
    "markov": "Markov (data-driven)",
}

CSS = """
.viz-root {
  color-scheme: light;
  --surface-1: #ffffff; --page: #f9f9f9;
  --text-primary: #191919; --text-secondary: #666666;
  --grid: #e7e7e7; --axis: #c2c2c2; --border: rgba(11,11,11,0.10);
  --series-1: #257de0; --series-2: #f47230;
  --div-pos: #257de0; --div-neg: #ec4647; --div-mid: #efefef;
  --good: #006c10; --critical: #dc3c3d;
}
@media (prefers-color-scheme: dark) {
  :root:where(:not([data-theme="light"])) .viz-root {
    color-scheme: dark;
    --surface-1: #191919; --page: #0b0b0b;
    --text-primary: #efefef; --text-secondary: #9c9c9c;
    --grid: #303030; --axis: #474747; --border: rgba(255,255,255,0.10);
    --series-1: #338ced; --series-2: #e76624;
    --div-pos: #338ced; --div-neg: #eb6263; --div-mid: #383838;
    --good: #53c556; --critical: #dc3c3d;
  }
}
:root[data-theme="dark"] .viz-root {
  color-scheme: dark;
  --surface-1: #191919; --page: #0b0b0b;
  --text-primary: #efefef; --text-secondary: #9c9c9c;
  --grid: #303030; --axis: #474747; --border: rgba(255,255,255,0.10);
  --series-1: #338ced; --series-2: #e76624;
  --div-pos: #338ced; --div-neg: #eb6263; --div-mid: #383838;
  --good: #53c556; --critical: #dc3c3d;
}
body { margin: 0; }
.viz-root { background: var(--page); color: var(--text-primary);
  font: 14px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; min-height: 100vh; }
main { max-width: 1080px; margin: 0 auto; padding: 32px 24px 64px; }
h1 { font-size: 26px; margin: 0 0 4px; }
h2 { font-size: 19px; margin: 0 0 4px; }
.sub, .note { color: var(--text-secondary); }
.note { font-size: 13px; margin: 8px 0 0; }
section.card { background: var(--surface-1); border: 1px solid var(--border);
  border-radius: 12px; padding: 20px 24px; margin: 20px 0; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px;
  margin-top: 20px; }
.tile { background: var(--surface-1); border: 1px solid var(--border); border-radius: 12px;
  padding: 14px 16px; }
.tile .label { color: var(--text-secondary); font-size: 13px; }
.tile .value { font-size: 26px; font-weight: 600; }
.tile .hint { color: var(--text-secondary); font-size: 12px; }
svg { display: block; max-width: 100%; height: auto; overflow: visible; }
svg text { fill: var(--text-secondary); font-size: 12px; font-family: inherit; }
svg text.ink { fill: var(--text-primary); }
svg .grid { stroke: var(--grid); stroke-width: 1; }
svg .axis { stroke: var(--axis); stroke-width: 1; }
svg .hit:hover + .mark, svg .mark:hover { opacity: .75; }
.legend { display: flex; gap: 16px; flex-wrap: wrap; color: var(--text-secondary);
  font-size: 13px; margin: 8px 0; }
.legend span::before { content: ""; display: inline-block; width: 10px; height: 10px;
  border-radius: 2px; margin-right: 6px; background: var(--c); vertical-align: -1px; }
details { margin-top: 10px; }
summary { cursor: pointer; color: var(--text-secondary); font-size: 13px; }
table { border-collapse: collapse; width: 100%; font-size: 13px; margin-top: 8px; }
th, td { padding: 5px 8px; border-bottom: 1px solid var(--border); text-align: right;
  font-variant-numeric: tabular-nums; }
th:first-child, td:first-child { text-align: left; }
th { color: var(--text-secondary); font-weight: 500; }
td.heat { text-align: center; }
.chip { font-size: 12px; padding: 1px 8px; border-radius: 10px; border: 1px solid var(--border);
  white-space: nowrap; }
.scroll { overflow-x: auto; }
select { font: inherit; padding: 4px 8px; border-radius: 6px; border: 1px solid var(--border);
  background: var(--surface-1); color: var(--text-primary); }
"""

JS = """
document.querySelectorAll('select[data-switch]').forEach(sel => {
  const group = sel.dataset.switch;
  const show = () => document.querySelectorAll(`[data-group="${group}"]`)
    .forEach(el => { el.hidden = el.dataset.key !== sel.value; });
  sel.addEventListener('change', show); show();
});
"""


def esc(x: object) -> str:
    return html.escape(str(x))


def pct(x: float | None, digits: int = 1) -> str:
    return "–" if x is None else f"{x * 100:.{digits}f}%"


def usd(x: float | None) -> str:
    if x is None:
        return "–"
    for div, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(x) >= div:
            return f"${x / div:.1f}{suffix}"
    return f"${x:,.0f}"


def num(x: float | None, digits: int = 2) -> str:
    return "–" if x is None else f"{x:.{digits}f}"


def _table(headers: list[str], rows: list[list[str]], summary: str = "Table view") -> str:
    head = "".join(f"<th>{esc(h)}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return (
        f'<details><summary>{esc(summary)}</summary><div class="scroll"><table>'
        f"<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div></details>"
    )


def _nice_max(v: float) -> float:
    if v <= 0:
        return 1.0
    for step in (0.01, 0.02, 0.05, 0.1, 0.2, 0.25, 0.5, 1, 2, 5, 10):
        if v <= step * 5:
            return step * 5 if v > step * 4 else step * max(1, int(v / step) + 1)
    return v


# ---------------------------------------------------------------------------
# Chart primitives
# ---------------------------------------------------------------------------


def _bar_path(x0: float, y: float, w: float, h: float, r: float = 4) -> str:
    """Horizontal bar, square at the baseline (x0), 4px rounded data end."""
    if w <= 0:
        return ""
    r = min(r, w, h / 2)
    return (
        f"M{x0:.1f},{y:.1f}h{w - r:.1f}a{r},{r} 0 0 1 {r},{r}v{h - 2 * r:.1f}"
        f"a{r},{r} 0 0 1 -{r},{r}h-{w - r:.1f}z"
    )


def hbar_chart(
    items: list[tuple[str, list[float | None], str]],
    series: list[tuple[str, str]],
    fmt=pct,
    width: int = 720,
    label_w: int = 190,
    xmax: float | None = None,
) -> str:
    """Horizontal (grouped) bars. items: (label, values per series, tooltip)."""
    n_series = len(series)
    bar_h, gap = 14, 2
    band = n_series * bar_h + (n_series - 1) * gap + 14
    plot_w = width - label_w - 60
    top = 22
    height = top + band * len(items) + 8
    vmax = xmax or _nice_max(max((v or 0) for _, vals, _ in items for v in vals))
    sx = plot_w / vmax
    out = [f'<svg viewBox="0 0 {width} {height}" role="img">']
    for i in range(5):
        x = label_w + plot_w * i / 4
        out.append(
            f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{top - 4}" y2="{height - 8}"/>'
        )
        out.append(
            f'<text x="{x:.1f}" y="{top - 8}" text-anchor="middle">{esc(fmt(vmax * i / 4))}</text>'
        )
    for idx, (label, vals, tip) in enumerate(items):
        y0 = top + idx * band + 7
        out.append(
            f'<text class="ink" x="{label_w - 10}" y="{y0 + (band - 14) / 2 + 4:.1f}" '
            f'text-anchor="end">{esc(label)}</text>'
        )
        for s, (v, (sname, color)) in enumerate(zip(vals, series, strict=True)):
            y = y0 + s * (bar_h + gap)
            w = max(0.0, (v or 0) * sx)
            t = f"{label} · {sname}: {fmt(v)}" + (f" · {tip}" if tip else "")
            out.append(
                f"<g><title>{esc(t)}</title>"
                f'<rect x="{label_w}" y="{y - 1}" width="{plot_w}" height="{bar_h + 2}" fill="transparent"/>'
                f'<path class="mark" d="{_bar_path(label_w, y, w, bar_h)}" fill="var({color})"/></g>'
            )
            out.append(f'<text x="{label_w + w + 6:.1f}" y="{y + 11}">{esc(fmt(v))}</text>')
    out.append(
        f'<line class="axis" x1="{label_w}" x2="{label_w}" y1="{top - 4}" y2="{height - 8}"/>'
    )
    out.append("</svg>")
    return "".join(out)


def interval_chart(rows: list[tuple[str, float, float, float, str]], width: int = 720) -> str:
    """Point estimate with a 90% interval per row: (label, point, lo, hi, tooltip)."""
    label_w, row_h, top = 210, 22, 22
    plot_w = width - label_w - 30
    height = top + row_h * len(rows) + 8
    vmax = _nice_max(max(hi for _, _, _, hi, _ in rows))
    sx = plot_w / vmax
    out = [f'<svg viewBox="0 0 {width} {height}" role="img">']
    for i in range(5):
        x = label_w + plot_w * i / 4
        out.append(
            f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{top - 4}" y2="{height - 8}"/>'
        )
        out.append(
            f'<text x="{x:.1f}" y="{top - 8}" text-anchor="middle">{pct(vmax * i / 4, 0)}</text>'
        )
    for i, (label, point, lo, hi, tip) in enumerate(rows):
        y = top + i * row_h + row_h / 2
        out.append(
            f'<text class="ink" x="{label_w - 10}" y="{y + 4}" text-anchor="end">{esc(label)}</text>'
        )
        out.append(
            f"<g><title>{esc(f'{label}: {pct(point)} (90% interval {pct(lo)} – {pct(hi)}) · {tip}')}</title>"
            f'<rect x="{label_w}" y="{y - row_h / 2}" width="{plot_w}" height="{row_h}" fill="transparent"/>'
            f'<line x1="{label_w + lo * sx:.1f}" x2="{label_w + hi * sx:.1f}" y1="{y}" y2="{y}" '
            f'stroke="var(--series-1)" stroke-width="2" stroke-linecap="round" opacity=".45"/>'
            f'<circle class="mark" cx="{label_w + point * sx:.1f}" cy="{y}" r="5" fill="var(--series-1)" '
            f'stroke="var(--surface-1)" stroke-width="2"/></g>'
        )
    out.append(
        f'<line class="axis" x1="{label_w}" x2="{label_w}" y1="{top - 4}" y2="{height - 8}"/>'
    )
    out.append("</svg>")
    return "".join(out)


def strip_chart(
    rows: list[tuple[str, list[tuple[str, float, bool]]]], fmt=num, width: int = 720
) -> str:
    """One row per model; a dot per scenario, the highlighted one in series-1."""
    label_w, row_h, top = 190, 26, 22
    plot_w = width - label_w - 30
    height = top + row_h * len(rows) + 8
    vmax = _nice_max(max(v for _, pts in rows for _, v, _ in pts))
    sx = plot_w / vmax
    out = [f'<svg viewBox="0 0 {width} {height}" role="img">']
    for i in range(5):
        x = label_w + plot_w * i / 4
        out.append(
            f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{top - 4}" y2="{height - 8}"/>'
        )
        out.append(
            f'<text x="{x:.1f}" y="{top - 8}" text-anchor="middle">{esc(fmt(vmax * i / 4))}</text>'
        )
    for i, (label, pts) in enumerate(rows):
        y = top + i * row_h + row_h / 2
        out.append(
            f'<text class="ink" x="{label_w - 10}" y="{y + 4}" text-anchor="end">{esc(label)}</text>'
        )
        vals = [v for _, v, _ in pts]
        out.append(
            f'<line x1="{label_w + min(vals) * sx:.1f}" x2="{label_w + max(vals) * sx:.1f}" '
            f'y1="{y}" y2="{y}" stroke="var(--axis)" stroke-width="2"/>'
        )
        for name, v, highlight in sorted(pts, key=lambda p: p[2]):
            color = "var(--series-1)" if highlight else "var(--text-secondary)"
            out.append(
                f"<g><title>{esc(f'{label} · {name}: {fmt(v)}')}</title>"
                f'<circle cx="{label_w + v * sx:.1f}" cy="{y}" r="9" fill="transparent"/>'
                f'<circle class="mark" cx="{label_w + v * sx:.1f}" cy="{y}" r="{5 if highlight else 4}" '
                f'fill="{color}" stroke="var(--surface-1)" stroke-width="2"/></g>'
            )
    out.append("</svg>")
    return "".join(out)


def heat_cell(value: float | None, scale: float, text: str, tip: str) -> str:
    """Diverging cell: blue = credited above truth, red = below, gray = on target."""
    if value is None:
        return f'<td class="heat" title="{esc(tip)}">–</td>'
    strength = min(1.0, abs(value) / scale) * 85
    pole = "--div-pos" if value >= 0 else "--div-neg"
    bg = f"color-mix(in oklab, var({pole}) {strength:.0f}%, var(--div-mid))"
    ink = "#ffffff" if strength > 55 else "var(--text-primary)"
    return (
        f'<td class="heat" style="background:{bg};color:{ink}" title="{esc(tip)}">{esc(text)}</td>'
    )


# ---------------------------------------------------------------------------
# Sections
# ---------------------------------------------------------------------------


def _exists(con, schema: str, table: str) -> bool:
    return bool(
        con.execute(
            "select count(*) from information_schema.tables where table_schema = ? and table_name = ?",
            [schema, table],
        ).fetchall()[0][0]
    )


def _q(con, sql: str, params=None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def section_headline(con) -> str:
    cov = _q(
        con,
        "select sum(opportunities) opps, sum(pipeline_usd) pipe, "
        "sum(unattributed_pipeline_usd) unattr from marts.fct_attribution_coverage",
    )[0]
    budget = con.execute("select sum(budget_usd) from staging.stg_campaigns").fetchall()[0][0]
    ev = _q(
        con,
        "select attribution_model, share_error_tvd from marts.fct_attribution_model_evaluation "
        "order by accuracy_rank",
    )
    robust = _q(
        con, "select roi_robustness, count(*) n from marts.fct_campaign_scorecard group by 1"
    )
    dependent = next((r["n"] for r in robust if r["roi_robustness"] == "model-dependent"), 0)
    total = sum(r["n"] for r in robust)
    tiles = [
        ("Pipeline", usd(cov["pipe"]), f"{cov['opps']:,} opportunities"),
        ("Campaign spend", usd(budget), f"{total} campaigns"),
        (
            "No campaign touch",
            pct(cov["unattr"] / cov["pipe"]),
            "of pipeline (sales-sourced or untracked)",
        ),
        (
            "Most accurate model here",
            MODEL_LABELS[ev[0]["attribution_model"]].split(" (")[0],
            f"share error {pct(ev[0]['share_error_tvd'])} vs {pct(ev[-1]['share_error_tvd'])} for the worst",
        ),
        (
            "ROI verdict depends on model",
            f"{dependent} of {total}",
            "campaigns profitable under some models only",
        ),
    ]
    return (
        '<div class="tiles">'
        + "".join(
            f'<div class="tile"><div class="label">{esc(a)}</div><div class="value">{esc(b)}</div>'
            f'<div class="hint">{esc(c)}</div></div>'
            for a, b, c in tiles
        )
        + "</div>"
    )


def section_accuracy(con) -> str:
    rows = _q(con, "select * from marts.fct_attribution_model_evaluation order by accuracy_rank")
    items = [
        (
            MODEL_LABELS[r["attribution_model"]],
            [r["share_error_tvd"]],
            f"rank correlation {num(r['rank_correlation'])}, top-5 overlap {r['top5_overlap']}/5",
        )
        for r in rows
    ]
    chart = hbar_chart(items, [("Share error", "--series-1")])
    table = _table(
        [
            "Model",
            "Share error (TVD)",
            "Rank corr. with truth",
            "Top-5 overlap",
            "Most over-credited",
            "Most under-credited",
        ],
        [
            [
                esc(MODEL_LABELS[r["attribution_model"]]),
                pct(r["share_error_tvd"]),
                num(r["rank_correlation"]),
                f"{r['top5_overlap']}/5",
                f"{esc(r['most_overcredited_campaign'])} (+{pct(r['max_overcredit_share'])})",
                f"{esc(r['most_undercredited_campaign'])} (−{pct(r['max_undercredit_share'])})",
            ]
            for r in rows
        ],
    )
    return (
        '<section class="card"><h2>Which model recovers the true campaign impact?</h2>'
        '<p class="sub">Share error: how much of the credited pipeline a model assigns to the '
        "wrong campaigns, against the simulated incremental pipeline (total variation distance; "
        "0% = perfect). Lower is better.</p>"
        f"{chart}{table}"
        '<p class="note">Ground truth is only knowable because the data is simulated: each '
        "campaign is removed from every journey it touched and the funnel replayed with the same "
        "random draws. Real CRM data has no such answer key.</p></section>"
    )


def section_disagreement(con) -> str:
    rows = _q(con, "select * from marts.fct_campaign_credit_vs_truth")
    by_campaign: dict[int, dict] = {}
    for r in rows:
        c = by_campaign.setdefault(
            r["campaign_id"], {"name": r["campaign_name"], "truth": r["true_pipeline_share"]}
        )
        c[r["attribution_model"]] = r
    models = [m for m in MODEL_LABELS if any(m in c for c in by_campaign.values())]
    top = sorted(by_campaign.values(), key=lambda c: -(c["truth"] or 0))[:15]
    scale = max(abs(r["share_error"] or 0) for r in rows) or 1
    head = "".join(f"<th>{esc(MODEL_LABELS[m])}</th>" for m in models)
    body = []
    for c in top:
        cells = []
        for m in models:
            r = c.get(m)
            err = r["share_error"] if r else None
            cells.append(
                heat_cell(
                    err,
                    scale,
                    pct(r["credited_pipeline_share"]) if r else "–",
                    f"{c['name']} · {MODEL_LABELS[m]}: credited {pct(r['credited_pipeline_share'])}, "
                    f"true {pct(c['truth'])}, error {'+' if (err or 0) >= 0 else ''}{pct(err)}"
                    if r
                    else "",
                )
            )
        body.append(f"<tr><td>{esc(c['name'])}</td><td>{pct(c['truth'])}</td>{''.join(cells)}</tr>")
    return (
        '<section class="card"><h2>Where the models disagree</h2>'
        '<p class="sub">Each cell is the share of credited pipeline a model gives a campaign. '
        "Blue: more than its true incremental share; red: less; gray: about right. "
        "Top 15 campaigns by true impact.</p>"
        '<div class="legend"><span style="--c:var(--div-pos)">Over-credited</span>'
        '<span style="--c:var(--div-mid)">On target</span>'
        '<span style="--c:var(--div-neg)">Under-credited</span></div>'
        f'<div class="scroll"><table><thead><tr><th>Campaign</th><th>True share</th>{head}</tr></thead>'
        f"<tbody>{''.join(body)}</tbody></table></div></section>"
    )


def section_channels(con) -> str:
    rows = _q(
        con,
        "select channel, attribution_model, pipeline_share_of_model, expected_revenue_roi "
        "from marts.fct_channel_performance",
    )
    truth = _q(
        con,
        "select distinct dimension_value as channel, true_share as share "
        "from marts.fct_attribution_bias where dimension = 'channel'",
    )
    truth_share = {r["channel"]: r["share"] for r in truth}
    share = defaultdict(dict)
    for r in rows:
        share[r["channel"]][r["attribution_model"]] = r["pipeline_share_of_model"]
    models = [m for m in MODEL_LABELS if any(m in s for s in share.values())]
    channels = sorted(share, key=lambda ch: -(truth_share.get(ch) or 0))
    scale = (
        max(
            abs((share[ch].get(m) or 0) - (truth_share.get(ch) or 0))
            for ch in channels
            for m in models
        )
        or 1
    )
    head = "".join(f"<th>{esc(MODEL_LABELS[m])}</th>" for m in models)
    body = []
    for ch in channels:
        t = truth_share.get(ch)
        cells = "".join(
            heat_cell(
                (share[ch].get(m) or 0) - (t or 0),
                scale,
                pct(share[ch].get(m)),
                f"{ch} · {MODEL_LABELS[m]}: {pct(share[ch].get(m))} of credited pipeline "
                f"(true incremental share {pct(t)})",
            )
            for m in models
        )
        body.append(f"<tr><td>{esc(ch)}</td><td>{pct(t)}</td>{cells}</tr>")
    return (
        '<section class="card"><h2>Channel credit by model</h2>'
        '<p class="sub">Share of credited pipeline per channel, coloured by the gap to the '
        "channel's true incremental share. High-volume, low-intent channels (paid social, "
        "content syndication) collect first-touch credit they did not earn; nurture and "
        "late-stage channels are under-credited by first touch.</p>"
        f'<div class="scroll"><table><thead><tr><th>Channel</th><th>True share</th>{head}</tr></thead>'
        f"<tbody>{''.join(body)}</tbody></table></div></section>"
    )


def _deals(r: dict) -> str:
    """Credited deals behind an interval; * when too few for it to be trusted."""
    n = r.get("credited_opportunities")
    if n is None:
        return "-"
    return f"{n}*" if n < MIN_DEALS_FOR_INTERVAL else str(n)


def section_bootstrap(con) -> str:
    if not _exists(con, "analysis", "bootstrap_campaign_shares"):
        return ""
    rows = _q(con, "select * from analysis.bootstrap_campaign_shares order by pipeline_rank")
    by_model = defaultdict(list)
    for r in rows:
        by_model[r["attribution_model"]].append(r)
    models = [m for m in MODEL_LABELS if m in by_model]
    options = "".join(
        f'<option value="{m}"{" selected" if m == "markov" else ""}>{esc(MODEL_LABELS[m])}</option>'
        for m in models
    )
    panels = []
    for m in models:
        top = by_model[m][:15]
        chart = interval_chart(
            [
                (
                    r["campaign_name"],
                    r["pipeline_share"],
                    r["share_p05"],
                    r["share_p95"],
                    f"rank {r['pipeline_rank']} (90%: {r['rank_p05']}–{r['rank_p95']}), "
                    f"P(top 5) {pct(r['prob_top5'], 0)}, {_deals(r)}",
                )
                for r in top
            ]
        )
        table = _table(
            ["Campaign", "Share", "90% interval", "Rank", "Rank 90% interval", "P(top 5)", "Deals"],
            [
                [
                    esc(r["campaign_name"]),
                    pct(r["pipeline_share"]),
                    f"{pct(r['share_p05'])} – {pct(r['share_p95'])}",
                    str(r["pipeline_rank"]),
                    f"{r['rank_p05']} – {r['rank_p95']}",
                    pct(r["prob_top5"], 0),
                    _deals(r),
                ]
                for r in by_model[m]
            ],
        )
        panels.append(f'<div data-group="boot" data-key="{m}">{chart}{table}</div>')
    n = rows[0]["replicates"]
    return (
        '<section class="card"><h2>How certain are the rankings?</h2>'
        f'<p class="sub">Credited pipeline share with a 90% bootstrap interval ({n} resamples of '
        "leads, each with its journey and deal; the Markov chain is refitted each time). "
        "Campaigns whose intervals overlap cannot be reliably ranked against each other. "
        "The intervals are too narrow: in a coverage study (make calibration) a nominal 90% "
        "interval contained the expected credit 74-82% of the time, and about half the time "
        f"for campaigns with fewer than {MIN_DEALS_FOR_INTERVAL} credited deals (marked *). "
        "They measure sampling noise, not whether the credit is causal.</p>"
        f'<label class="sub">Model <select data-switch="boot">{options}</select></label>'
        f"{''.join(panels)}</section>"
    )


def section_roi(con) -> str:
    rows = _q(
        con, "select * from marts.fct_campaign_scorecard order by consensus_pipeline_share desc"
    )
    chips = {
        "profitable under every model": ("var(--good)", "Profitable under every model"),
        "unprofitable under every model": ("var(--critical)", "Unprofitable under every model"),
        "model-dependent": ("var(--text-secondary)", "Depends on the model"),
    }

    def flags(r):
        out = []
        if r["is_high_pipeline_low_win"]:
            out.append("big pipeline share, low win rate")
        if r["is_efficient_low_volume"]:
            out.append("strong ROI from few opportunities")
        if r["is_volume_without_value"]:
            out.append("many leads, low lead-to-opportunity rate")
        return ", ".join(out)

    body = []
    for r in rows:
        color, text = chips.get(r["roi_robustness"], ("var(--text-secondary)", r["roi_robustness"]))
        mark = (
            "✓"
            if "every model" in text and "Unprofitable" not in text
            else ("✕" if "Unprofitable" in text else "~")
        )
        body.append(
            [
                esc(r["campaign_name"]),
                usd(r["budget_usd"]),
                pct(r["consensus_pipeline_share"]),
                f"{num(r['min_expected_revenue_roi'])} … {num(r['max_expected_revenue_roi'])}",
                f"{r['best_expected_revenue_rank']} – {r['worst_expected_revenue_rank']}",
                f'<span class="chip" style="border-color:{color}">{mark} {esc(text)}</span>',
                esc(flags(r)),
            ]
        )
    head = "".join(
        f"<th>{h}</th>"
        for h in [
            "Campaign",
            "Budget",
            "Consensus share",
            "Expected-revenue ROI range",
            "Revenue rank range",
            "Verdict",
            "Flags",
        ]
    )
    rows_html = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in body)
    return (
        '<section class="card"><h2>Campaign scorecard: is the ROI verdict robust?</h2>'
        '<p class="sub">Expected-revenue ROI (stage-weighted pipeline minus budget, over budget) '
        "under the most and least generous model. A campaign whose range straddles zero is "
        "profitable or not depending on the attribution model chosen.</p>"
        f'<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{rows_html}</tbody>'
        "</table></div></section>"
    )


def section_reallocation(con) -> str:
    rows = _q(con, "select * from marts.fct_budget_reallocation_scenarios")
    by = defaultdict(dict)
    for r in rows:
        by[r["decision_model"]][r["evaluation_basis"]] = r
    models = [m for m in MODEL_LABELS if m in by]
    items = [
        (
            MODEL_LABELS[m],
            [
                by[m].get(m, {}).get("projected_pipeline_change_pct"),
                by[m].get("ground_truth", {}).get("projected_pipeline_change_pct"),
            ],
            f"moves {usd(by[m].get(m, {}).get('budget_moved_usd'))}",
        )
        for m in sorted(
            models,
            key=lambda m: (
                -(by[m].get("ground_truth", {}).get("projected_pipeline_change_pct") or 0)
            ),
        )
    ]
    chart = hbar_chart(
        items,
        [
            ("Promised by the model", "--series-1"),
            ("Actually delivered (ground truth)", "--series-2"),
        ],
    )
    share = rows[0]["budget_moved_usd"] if rows else None
    return (
        '<section class="card"><h2>What-if: move budget from the bottom to the top quartile</h2>'
        '<p class="sub">Each model ranks campaigns by expected-revenue ROI and moves '
        f"budget ({usd(share)} for the first model) from its bottom quartile to its top quartile, "
        "assuming diminishing returns. Blue is the uplift the model itself predicts; orange is "
        "the uplift measured with the true incremental effects.</p>"
        '<div class="legend"><span style="--c:var(--series-1)">Promised by the model</span>'
        '<span style="--c:var(--series-2)">Delivered (ground truth)</span></div>'
        f"{chart}"
        + _table(
            ["Decision model", "Promised", "Delivered", "Budget moved"],
            [
                [esc(i[0]), pct(i[1][0]), pct(i[1][1]), esc(i[2].replace("moves ", ""))]
                for i in items
            ],
        )
        + "</section>"
    )


def section_concentration(con) -> str:
    rows = _q(con, "select * from marts.fct_revenue_concentration where measure = 'pipeline'")
    models = {r["attribution_model"]: r for r in rows}
    items = [
        (
            MODEL_LABELS[m],
            [models[m]["top_3_share"]],
            f"HHI {num(models[m]['hhi'], 3)}, {num(models[m]['effective_campaigns'], 1)} effective "
            f"campaigns, {models[m]['campaigns_for_80_pct']} campaigns reach 80%",
        )
        for m in sorted(models, key=lambda m: -models[m]["top_3_share"])
    ]
    chart = hbar_chart(items, [("Top-3 campaign share", "--series-1")])
    return (
        '<section class="card"><h2>How concentrated is pipeline?</h2>'
        '<p class="sub">Share of credited pipeline held by the three largest campaigns. '
        "How concentrated revenue looks depends on the attribution model.</p>"
        f"{chart}"
        + _table(
            [
                "Model",
                "Top-3 share",
                "HHI",
                "Effective campaigns",
                "Campaigns for 80%",
                "Largest campaign",
            ],
            [
                [
                    esc(MODEL_LABELS[m]),
                    pct(r["top_3_share"]),
                    num(r["hhi"], 3),
                    num(r["effective_campaigns"], 1),
                    str(r["campaigns_for_80_pct"]),
                    esc(r["top_campaign_name"]),
                ]
                for m, r in models.items()
            ],
        )
        + "</section>"
    )


def section_robustness(con) -> str:
    if not _exists(con, "analysis", "robustness_scenarios"):
        return ""
    rows = _q(con, "select * from analysis.robustness_scenarios")
    by_model = defaultdict(list)
    for r in rows:
        by_model[r["attribution_model"]].append(
            (r["scenario"], r["share_error_tvd"], r["scenario"] == "baseline")
        )
    models = sorted(by_model, key=lambda m: sum(v for _, v, _ in by_model[m]) / len(by_model[m]))
    chart = strip_chart([(MODEL_LABELS[m], by_model[m]) for m in models], fmt=lambda v: pct(v, 0))
    scenarios = list(dict.fromkeys(r["scenario"] for r in rows))
    desc = {r["scenario"]: r["scenario_description"] for r in rows}
    cell = {(r["scenario"], r["attribution_model"]): r for r in rows}
    table = _table(
        ["Scenario", *[MODEL_LABELS[m] for m in models]],
        [
            [esc(f"{s}: {desc[s]}")]
            + [
                f"{pct(cell[(s, m)]['share_error_tvd'])} (#{cell[(s, m)]['accuracy_rank']})"
                + (
                    f", ρ={num(cell[(s, m)]['rank_stability_vs_baseline'])}"
                    if cell[(s, m)]["rank_stability_vs_baseline"] is not None and s != "baseline"
                    else ""
                )
                if (s, m) in cell
                else "–"
                for m in models
            ]
            for s in scenarios
        ],
        "Table view (share error, accuracy rank, rank stability ρ vs baseline)",
    )
    return (
        '<section class="card"><h2>Do the conclusions survive a different world?</h2>'
        '<p class="sub">Share error of each model across re-simulated worlds (other seeds), '
        "perfect and heavily degraded tracking, and with a whole channel dropped from tracking. "
        "Blue is the baseline; gray dots are the other scenarios. Models are sorted by average "
        "error.</p>"
        f"{chart}{table}"
        '<p class="note">If one model were reliably best it would sit left of the others in every '
        "row. A model that wins in one world and loses in another is a reason to treat any single "
        "model's ranking with caution. The dropped-Webinar scenario sits far right for every "
        "model: when a channel with real impact stops being tracked, every model must "
        "mis-assign its credit. That measures the cost of the tracking gap, not model quality.</p>"
        "</section>"
    )


def build_report(db: Path, out: Path, read_only: bool = True) -> Path:
    """Render the report. ``read_only=False`` is for callers that already
    hold a read-write connection to ``db`` in the same process (DuckDB
    refuses a second connection with a different configuration)."""
    con = duckdb.connect(str(db), read_only=read_only)
    try:
        as_of = con.execute("select max(_extract_date) from raw.raw_leads").fetchall()[0][0]
        sections = [
            section_headline(con),
            section_accuracy(con),
            section_disagreement(con),
            section_bootstrap(con),
            section_robustness(con),
            section_channels(con),
            section_roi(con),
            section_reallocation(con),
            section_concentration(con),
        ]
    finally:
        con.close()
    doc = (
        '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>Campaign attribution report</title><style>{CSS}</style></head>"
        '<body><div class="viz-root"><main>'
        "<h1>Campaign attribution report</h1>"
        f'<p class="sub">Synthetic CRM data as of {esc(as_of)} · generated '
        f"{datetime.now():%Y-%m-%d %H:%M} · seven attribution models evaluated against simulated "
        "ground truth</p>" + "".join(sections) + f"</main></div><script>{JS}</script></body></html>"
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(doc, encoding="utf-8")
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the static HTML attribution report")
    parser.add_argument("--db", default="warehouse.duckdb")
    parser.add_argument(
        "--out", default=str(REPO_ROOT / "target" / "report" / "attribution_report.html")
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    configure_logging(args.verbose)
    path = build_report(Path(args.db), Path(args.out))
    print(f"Report written to {path}")


if __name__ == "__main__":
    main()
