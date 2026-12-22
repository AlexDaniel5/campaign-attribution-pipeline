"""Campaign attribution dashboard.

    make dashboard                      # or:
    streamlit run dashboard/app.py -- --db warehouse.duckdb

Reads the dbt marts of a built warehouse (read-only). Sensitivity controls
that need different dbt vars (attribution cutoff, budget assumptions)
rebuild only the affected models on a cached COPY of the warehouse
(campaign_attribution.whatif), so no attribution logic is duplicated here.
"""

from __future__ import annotations

import argparse
import contextlib
import os
import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:  # `streamlit run` does not install the package
    sys.path.insert(0, str(REPO_ROOT))

from campaign_attribution.dashboard_data import (  # noqa: E402
    MIN_DEALS_FOR_INTERVAL,
    MODEL_LABELS,
    TRUTH_LABELS,
    Warehouse,
)
from campaign_attribution.whatif import whatif_warehouse  # noqa: E402

# Palette: the validated reference palette (dataviz skill), the same steps
# as the static report, for the data marks only. Text, grid and axes are
# left to Streamlit's Plotly theme, which styles them in the browser for the
# theme actually shown: Streamlit cannot always tell the server which theme
# that is (st.context.theme is unreliable on first load), so a wrong guess
# here must never make text unreadable. "ref" marks a reference (the true
# share, zero lines) in a grey that reads on both backgrounds; "ring" is the
# surface-coloured outline around markers.
PALETTE = {
    "light": {
        "series1": "#257de0", "series2": "#f47230", "pos": "#257de0", "neg": "#ec4647",
        "muted": "#c2c2c2", "ref": "#808080", "ring": "#ffffff",
        "seq": ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
    },
    "dark": {
        "series1": "#338ced", "series2": "#e76624", "pos": "#338ced", "neg": "#eb6263",
        "muted": "#5c5c5c", "ref": "#8c8c8c", "ring": "#0e1117",
        "seq": ["#0e3d7e", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#9dc8f7", "#cce3fd"],
    },
}  # fmt: skip

LIMITATIONS = """
**What this dashboard can and cannot tell you**

* **The data is simulated.** Every lead, touch and deal comes from
  `campaign_attribution.generator`. Because the simulation knows each
  campaign's true causal effect (counterfactual replays with common random
  numbers), the models can be scored against ground truth: that is the
  point of the project, and it is impossible with real CRM data.
* **Attribution is descriptive, not causal.** Every model here distributes
  credit for pipeline that happened across the touches that preceded it. A
  campaign can collect credit without having caused anything (it touched
  leads who would have converted anyway). Accuracy against the simulated
  truth shows which rules happen to track causal effects *in this
  simulation*; it does not make any model a causal estimate. Causal claims
  need experiments (holdouts, geo tests) or quasi-experimental designs.
* **The simulation's assumptions shape the scores.** In the default world
  strong channels sit late in journeys and the touch that tips a lead over
  is the last one before the opportunity, which favours last-touch-like
  rules. Controlled experiments that change either move the winner:
  linear wins when touches are equally effective, first touch when first
  touches carry the effect (`make experiments`, README). The ranking is a
  property of this generator, not evidence about real buyers.
* **The definition of truth matters.** Leave-one-out credits every
  campaign whose removal would lose the deal; Shapley splits a deal's
  joint effect evenly; "acquisition necessary" assumes no lead, and so no
  later touch, without the campaign that acquired it. The best model
  changes with the definition (*Overview*).
* **Uncertainty.** Point estimates hide sampling noise; see the
  *Uncertainty* tab before acting on small differences between campaigns.
  The 90% intervals are narrower than they claim: in a coverage study
  they contained the expected credit 74-82% of the time, and about half
  the time for campaigns with fewer than 10 credited deals (flagged).
* **Budget what-ifs** assume pipeline ~ budget ^ elasticity; the
  absolute projections depend on that assumption, the comparison between
  decision models is the useful part.
"""


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------


def _db_path() -> Path:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", "warehouse.duckdb"))
    args, _ = parser.parse_known_args()
    path = Path(args.db)
    return path if path.is_absolute() else (REPO_ROOT / path)


def _dbt_vars() -> dict:
    return yaml.safe_load((REPO_ROOT / "dbt_project.yml").read_text())["vars"]


def _theme() -> dict:
    # A configured theme wins: st.context.theme can report "light" on the
    # first run of a dark session. Only the marks' shades depend on this.
    kind = st.get_option("theme.base")
    if not kind:
        with contextlib.suppress(AttributeError):  # older Streamlit has no st.context.theme
            kind = st.context.theme.type
    return PALETTE["dark" if kind == "dark" else "light"]


@st.cache_data(show_spinner=False)
def _load(path: str, version: tuple, what: str, *args) -> pd.DataFrame | dict:
    """Cached query: invalidated when the warehouse file changes."""
    return getattr(Warehouse(Path(path)), what)(*args)


def _version(db: Path) -> tuple:
    """Changes to the warehouse: the file and its write-ahead log."""
    wal = db.with_name(db.name + ".wal")
    return (db.stat().st_mtime_ns, wal.stat().st_mtime_ns if wal.exists() else None)


def load(db: Path, what: str, *args):
    try:
        return _load(str(db), _version(db), what, *args)
    except duckdb.IOException as err:
        if "lock" not in str(err).lower():
            raise
        # DuckDB locks the file per process: a pipeline run is writing it.
        st.warning(
            f"`{db.name}` is being written by another process (a pipeline run). "
            "Reload the page when it has finished; nothing is cached until then."
        )
        st.stop()


def whatif(db: Path, **vars_) -> Path:
    """Warehouse copy rebuilt by dbt with ``vars_`` (cached on disk by whatif.py)."""
    return whatif_warehouse(db, vars_)


def style(fig: go.Figure, c: dict, *, height: int = 420, x_pct: bool = False) -> go.Figure:
    fig.update_layout(
        height=height,
        margin={"l": 10, "r": 10, "t": 30, "b": 10},
        font={"size": 13},
        legend={"orientation": "h", "y": 1.08, "x": 0},
        hoverlabel={"font_size": 13},
        barcornerradius=4,
    )
    if x_pct:
        fig.update_xaxes(tickformat=".0%")
    return fig


def dot(c: dict, size: int) -> dict:
    """A series marker with a surface-coloured ring (separates overlaps)."""
    return {"size": size, "color": c["series1"], "line": {"width": 2, "color": c["ring"]}}


def chart(fig: go.Figure, key: str) -> None:
    st.plotly_chart(fig, key=key, config={"displayModeBar": False})


def _column_config(df: pd.DataFrame) -> dict:
    """Readable labels and number formats inferred from column names."""
    config = {}
    for col in df.columns:
        label = col.replace("_usd", "").replace("_", " ")
        if "rank" in col.split("_") and pd.api.types.is_numeric_dtype(df[col]):
            config[col] = st.column_config.NumberColumn(label, format="%d")  # not rank_p05 = 300%
        elif col.endswith("_usd") or col == "budget_usd":
            config[col] = st.column_config.NumberColumn(label, format="dollar")
        elif set(col.split("_")) & {"roi", "share", "rate", "tvd", "frac", "p05", "p95"}:
            config[col] = st.column_config.NumberColumn(label, format="percent")
        elif set(col.split("_")) & {"ratio", "correlation", "stability"}:
            config[col] = st.column_config.NumberColumn(label, format="%.2f")
        elif pd.api.types.is_float_dtype(df[col]):
            config[col] = st.column_config.NumberColumn(label, format="%.1f")
        else:
            config[col] = st.column_config.Column(label)
    return config


def table(df: pd.DataFrame, **kw) -> None:
    st.dataframe(df, hide_index=True, column_config=_column_config(df), **kw)


def usd(x: float) -> str:
    if x is None or pd.isna(x):
        return "-"
    for unit, div in (("B", 1e9), ("M", 1e6), ("k", 1e3)):
        if abs(x) >= div:
            return f"${x / div:,.1f}{unit}"
    return f"${x:,.0f}"


# ---------------------------------------------------------------------------
# Sections
# ---------------------------------------------------------------------------


GLOSSARY = """
**Five numbers that are easy to confuse**

* **Pipeline**: the amount of every opportunity created. Observed in the CRM.
* **Attributed (credited) pipeline**: that pipeline divided among campaigns
  by an attribution model. A rule, not a measurement: it changes with the
  model, and always adds up to the pipeline of deals with a campaign touch.
* **Won revenue**: amounts of opportunities closed won. Realised.
* **Expected-revenue ROI**: a campaign's credited won revenue plus its open
  pipeline x stage win probability, over its budget, minus 1. An estimate
  built on the credit, so it inherits the model's choices.
* **Incremental pipeline**: the pipeline that would not exist without the
  campaign, from the simulation's replays. Causal. Real CRM data never
  shows it; a holdout test estimates it.

Attribution answers "which campaigns touched the deals we won?", not
"which campaigns caused them?". Only the last one is causal.
"""


def overview(db: Path, c: dict) -> None:
    h = load(db, "headline")
    cols = st.columns(5)
    cols[0].metric("Opportunities", f"{h['opportunities']:,.0f}", help=f"As of {h['as_of']}")
    cols[1].metric("Pipeline", usd(h["pipeline_usd"]), help="Amount of every opportunity created.")
    cols[2].metric("Won revenue", usd(h["won_usd"]), help="Realised: closed-won amounts.")
    cols[3].metric("Campaign budget", usd(h["budget_usd"]))
    cols[4].metric(
        "Unattributed pipeline",
        f"{h['unattributed_share']:.0%}",
        help="Pipeline from opportunities with no recorded campaign touch before the "
        "attribution cutoff (outbound, direct, or lost tracking). No model can credit it.",
    )
    inc = load(db, "incrementality")
    if inc:
        cols = st.columns(5)
        cols[0].metric(
            "Incremental pipeline (simulated)",
            usd(inc["shapley_usd"]),
            help="Pipeline the campaigns caused: each deal's pipeline minus what the lead "
            "would have produced untouched, from the simulation's replays (Shapley). "
            "Real CRM data cannot show this.",
        )
        cols[1].metric(
            "Credited but not incremental",
            f"{inc['credited_not_incremental_share']:.0%}",
            help="Share of the pipeline every model credits to campaigns that those leads "
            "would have produced without any campaign. The same for every model: each one "
            "credits all of a touched deal.",
        )
    with st.expander("How to read these numbers"):
        st.markdown(GLOSSARY)

    ev = load(db, "evaluation")
    if ev.empty:
        st.info("No ground truth loaded: model accuracy needs the simulation table.")
        return
    st.subheader("Which attribution model tracks the true causal effects best?")
    col1, col2 = st.columns(2)
    truth_basis = (
        col1.segmented_control(
            "Truth",
            list(TRUTH_LABELS),
            default="leave_one_out",
            format_func=TRUTH_LABELS.get,
            key="truth_basis",
            help="Leave-one-out: what each campaign's removal would lose (joint effects counted "
            "for every campaign involved). Shapley: each deal's effect split fairly between its "
            "campaigns. Acquisition necessary: without the campaign that acquired a lead there "
            "is no lead, so it shares in everything after it.",
        )
        or "leave_one_out"
    )
    metric_options = ["campaign"] if truth_basis == "leave_one_out" else ["campaign", "journey"]
    metric = (
        col2.segmented_control(
            "Scored on",
            metric_options,
            default="campaign",
            format_func={"campaign": "campaign totals", "journey": "each deal's split"}.get,
            key="accuracy_metric",
            help="Campaign totals let errors cancel out across deals. Each deal's split scores "
            "how every opportunity is divided (Shapley truths only).",
        )
        or "campaign"
    )
    acc = load(db, "accuracy", truth_basis, metric)
    if acc.empty:  # a warehouse built before these marts existed
        acc = ev.rename(columns={"share_error_tvd": "error"})
    best = acc[acc["attribution_model"].isin(MODEL_LABELS)].iloc[0]
    st.caption(
        ("Share error = how much of the credit goes to the wrong campaigns, comparing campaign "
         "totals" if metric == "campaign" else
         "Split error = for each opportunity, how much of its credit goes to the wrong "
         "campaigns, weighted by pipeline")
        + f" against the truth ({TRUTH_LABELS[truth_basis]}, simulation only). Lower is "
        f"better. Best here: **{best['model']}** ({best['error']:.0%}). The best model "
        "changes with the definition of truth and the scoring: no choice here is neutral."
    )  # fmt: skip
    acc = acc.sort_values("error", ascending=False)
    colors = [
        c["muted"] if m not in MODEL_LABELS else c["series1"] for m in acc["attribution_model"]
    ]
    fig = go.Figure(
        go.Bar(
            x=acc["error"],
            y=acc["model"],
            orientation="h",
            marker_color=colors,
            hovertemplate="<b>%{y}</b><br>error %{x:.1%}<extra></extra>",
            texttemplate="%{x:.0%}",
            textposition="outside",
        )
    )
    chart(style(fig, c, height=360, x_pct=True), "acc")
    with st.expander("Table view"):
        table(acc.drop(columns=["attribution_model"]))
        if truth_basis == "leave_one_out" and metric == "campaign":
            table(
                ev[["model", "share_error_tvd", "rank_correlation", "top5_overlap",
                    "most_overcredited_campaign", "most_undercredited_campaign"]]
            )  # fmt: skip


def compare_models(db: Path, c: dict, model: str) -> None:
    roi = load(db, "roi")
    st.subheader("Campaign share of credited pipeline, by model")
    st.caption(
        "Each column sums to 100%. Rows sorted by the consensus (mean) share. Where a row "
        "changes colour across columns, the campaign's importance depends on the model."
    )
    pivot = roi.pivot_table(index="campaign_name", columns="model", values="pipeline_share")
    pivot = pivot[[m for m in MODEL_LABELS.values() if m in pivot.columns]]
    pivot = pivot.loc[pivot.mean(axis=1).sort_values(ascending=False).index]
    fig = go.Figure(
        go.Heatmap(
            z=pivot.values,
            x=pivot.columns,
            y=pivot.index,
            colorscale=[[i / (len(c["seq"]) - 1), col] for i, col in enumerate(c["seq"])],
            hovertemplate="%{y}<br>%{x}: %{z:.1%}<extra></extra>",
            colorbar={"tickformat": ".0%", "title": "share"},
            xgap=2,
            ygap=2,
        )
    )
    fig.update_yaxes(autorange="reversed")
    chart(style(fig, c, height=max(420, 22 * len(pivot))), "heat")

    truth = load(db, "credit_vs_truth")
    if truth.empty:
        return
    st.subheader(f"{MODEL_LABELS[model]}: credited share vs true incremental share")
    st.caption(
        "Points on the diagonal are credited exactly in proportion to their causal effect "
        "(simulation only). Above the line: over-credited."
    )
    t = truth[truth["attribution_model"] == model]
    hi = float(max(t["credited_pipeline_share"].max(), t["true_pipeline_share"].max()) * 1.1)
    fig = go.Figure(
        [
            go.Scatter(
                x=[0, hi], y=[0, hi], mode="lines", line={"color": c["muted"], "dash": "dot"},
                hoverinfo="skip", showlegend=False,
            ),
            go.Scatter(
                x=t["true_pipeline_share"], y=t["credited_pipeline_share"], mode="markers",
                marker=dot(c, 10),
                text=t["campaign_name"], showlegend=False,
                hovertemplate="<b>%{text}</b><br>true %{x:.1%}<br>credited %{y:.1%}<extra></extra>",
            ),
        ]
    )  # fmt: skip
    fig.update_xaxes(title="true share of incremental pipeline", tickformat=".0%")
    fig.update_yaxes(title="credited share", tickformat=".0%")
    chart(style(fig, c, height=460), "cvt")


def roi_rankings(db: Path, c: dict, model: str) -> None:
    roi = load(db, "roi")
    r = roi[roi["attribution_model"] == model].sort_values("expected_revenue_roi")
    st.subheader(f"Expected-revenue ROI by campaign: {MODEL_LABELS[model]}")
    st.caption(
        "Expected revenue = won revenue + open pipeline x stage win probability (seed "
        "`opportunity_stage_probabilities`). ROI = expected revenue / budget - 1. Blue: "
        "returns more than it costs under this model; red: less."
    )
    colors = [c["pos"] if v >= 0 else c["neg"] for v in r["expected_revenue_roi"].fillna(0)]
    fig = go.Figure(
        go.Bar(
            x=r["expected_revenue_roi"],
            y=r["campaign_name"],
            orientation="h",
            marker_color=colors,
            customdata=r[["budget_usd", "credited_pipeline_usd", "credited_won_revenue_usd"]],
            hovertemplate="<b>%{y}</b><br>ROI %{x:.0%}<br>budget $%{customdata[0]:,.0f}<br>"
            "credited pipeline $%{customdata[1]:,.0f}<br>credited won $%{customdata[2]:,.0f}"
            "<extra></extra>",
        )
    )
    chart(style(fig, c, height=max(420, 20 * len(r)), x_pct=True), "roi")

    st.subheader("Credited pipeline vs credited won revenue")
    st.caption(
        "Pipeline is created early, revenue is closed late: campaigns far below the trend "
        "generate pipeline that does not close (or has not closed yet)."
    )
    fig = go.Figure(
        go.Scatter(
            x=r["credited_pipeline_usd"], y=r["credited_won_revenue_usd"], mode="markers",
            marker=dot(c, 10),
            text=r["campaign_name"],
            hovertemplate="<b>%{text}</b><br>pipeline $%{x:,.0f}<br>won $%{y:,.0f}<extra></extra>",
        )
    )  # fmt: skip
    fig.update_xaxes(title="credited pipeline (USD)")
    fig.update_yaxes(title="credited won revenue (USD)")
    chart(style(fig, c, height=420), "pvw")
    with st.expander("Table view"):
        table(
            r.sort_values("expected_revenue_roi", ascending=False)[
                ["campaign_name", "channel", "budget_usd", "credited_opportunities",
                 "credited_pipeline_usd", "credited_won_revenue_usd",
                 "credited_expected_revenue_usd", "expected_revenue_roi", "expected_roi_rank"]
            ]
        )  # fmt: skip


def model_dependent(db: Path, c: dict, model: str) -> None:
    dep = load(db, "model_dependent")
    roi = load(db, "roi")
    st.subheader("Campaigns whose profitability depends on the model")
    if dep.empty:
        st.success("Every campaign is profitable under all models or under none.")
        return
    st.caption(
        f"{len(dep)} campaigns are profitable (expected-revenue ROI > 0) under some models and "
        "not others. Each row spans the lowest to the highest ROI across models; the "
        f"highlighted dot is {MODEL_LABELS[model]}. Decisions on these campaigns rest on the "
        "choice of model, not on the data."
    )
    names = dep["campaign_name"].tolist()
    sub = roi[roi["campaign_name"].isin(names)]
    fig = go.Figure()
    for _, row in dep.iterrows():
        fig.add_trace(
            go.Scatter(
                x=[row["min_expected_revenue_roi"], row["max_expected_revenue_roi"]],
                y=[row["campaign_name"]] * 2, mode="lines",
                line={"color": c["muted"], "width": 2}, hoverinfo="skip", showlegend=False,
            )
        )  # fmt: skip
    others = sub[sub["attribution_model"] != model]
    mine = sub[sub["attribution_model"] == model]
    fig.add_trace(
        go.Scatter(
            x=others["expected_revenue_roi"], y=others["campaign_name"], mode="markers",
            marker={"size": 8, "color": c["muted"]}, name="other models", text=others["model"],
            hovertemplate="%{y}<br>%{text}: ROI %{x:.0%}<extra></extra>",
        )
    )  # fmt: skip
    fig.add_trace(
        go.Scatter(
            x=mine["expected_revenue_roi"], y=mine["campaign_name"], mode="markers",
            marker=dot(c, 11),
            name=MODEL_LABELS[model], hovertemplate="%{y}<br>ROI %{x:.0%}<extra></extra>",
        )
    )  # fmt: skip
    fig.add_vline(x=0, line_color=c["ref"], line_width=1)
    chart(style(fig, c, height=max(360, 28 * len(dep)), x_pct=True), "dep")
    with st.expander("Table view"):
        table(
            dep[["campaign_name", "channel", "budget_usd", "profitable_models",
                 "attribution_models", "min_expected_revenue_roi", "max_expected_revenue_roi",
                 "best_expected_revenue_rank", "worst_expected_revenue_rank"]]
        )  # fmt: skip


def channels(db: Path, c: dict, model: str) -> None:
    st.subheader("Do models favour some kinds of campaign?")
    dimension = st.segmented_control(
        "Group campaigns by",
        ["channel", "campaign_type", "channel_group"],
        default="channel",
        format_func=lambda d: d.replace("_", " "),
        key="bias_dim",
    )
    bias = load(db, "bias", dimension or "channel")
    if bias.empty:
        st.info("No ground truth loaded.")
        return
    st.caption(
        "Share of credited pipeline per group under each model, against the group's share of "
        "TRUE incremental pipeline (diamond). Grey dots: the other models. A group that every "
        "model places right of its diamond is systematically over-credited."
    )
    order = bias.drop_duplicates("dimension_value").sort_values("true_share")["dimension_value"]
    truth = bias.drop_duplicates("dimension_value")
    others = bias[bias["attribution_model"] != model]
    mine = bias[bias["attribution_model"] == model]
    fig = go.Figure(
        [
            go.Scatter(
                x=others["credited_share"], y=others["dimension_value"], mode="markers",
                marker={"size": 8, "color": c["muted"]}, name="other models", text=others["model"],
                hovertemplate="%{y}<br>%{text}: %{x:.1%}<extra></extra>",
            ),
            go.Scatter(
                x=truth["true_share"], y=truth["dimension_value"], mode="markers",
                marker={"size": 12, "symbol": "diamond", "color": c["ref"]}, name="true share",
                hovertemplate="%{y}<br>true share %{x:.1%}<extra></extra>",
            ),
            go.Scatter(
                x=mine["credited_share"], y=mine["dimension_value"], mode="markers",
                marker=dot(c, 11),
                name=MODEL_LABELS[model], customdata=mine["credit_to_truth_ratio"],
                hovertemplate="%{y}<br>credited %{x:.1%} (%{customdata:.2f}x truth)<extra></extra>",
            ),
        ]
    )  # fmt: skip
    fig.update_yaxes(categoryorder="array", categoryarray=list(order))
    chart(style(fig, c, height=max(320, 42 * len(order)), x_pct=True), "bias")
    with st.expander("Table view"):
        table(
            bias.pivot_table(
                index="dimension_value", columns="model", values="credit_to_truth_ratio"
            )
            .round(2)
            .reset_index(),
        )  # fmt: skip
    ch = load(db, "channels")
    mine = ch[ch["attribution_model"] == model].sort_values("expected_revenue_roi")
    st.subheader(f"Channel economics: {MODEL_LABELS[model]}")
    table(
        mine[["channel", "campaigns", "budget_usd", "credited_opportunities",
              "credited_pipeline_usd", "credited_won_revenue_usd", "expected_revenue_roi",
              "cost_per_credited_opportunity_usd"]]
    )  # fmt: skip


def sensitivity(db: Path, c: dict, dbt_vars: dict) -> None:
    grid = load(db, "half_life_grid")
    default_hl = int(dbt_vars["time_decay_half_life_days"])
    st.subheader("Time-decay half-life")
    hl = st.select_slider(
        "Half-life (days): a touch loses half its weight every N days before the deal",
        options=sorted(grid["half_life_days"].unique()),
        value=30 if 30 in set(grid["half_life_days"]) else default_hl,
    )
    st.caption(
        f"Computed by dbt (`fct_time_decay_sensitivity`) for every half-life on the grid. "
        f"Short half-lives approach last touch, long ones approach linear. Compared with the "
        f"production setting ({default_hl} days); the 15 campaigns with most credit shown."
    )
    base = grid[grid["half_life_days"] == default_hl].set_index("campaign_id")
    cur = grid[grid["half_life_days"] == hl].set_index("campaign_id")
    top = base.sort_values("pipeline_share", ascending=False).head(15).index
    df = pd.DataFrame(
        {
            "name": base.loc[top, "campaign_name"],
            "default": base.loc[top, "pipeline_share"],
            "selected": cur.loc[top, "pipeline_share"],
        }
    ).iloc[::-1]
    fig = go.Figure()
    if hl != default_hl:
        for _, row in df.iterrows():
            fig.add_trace(
                go.Scatter(
                    x=[row["default"], row["selected"]], y=[row["name"]] * 2, mode="lines",
                    line={"color": c["muted"], "width": 2}, hoverinfo="skip", showlegend=False,
                )
            )  # fmt: skip
    fig.add_trace(
        go.Scatter(
            x=df["default"], y=df["name"], mode="markers", name=f"{default_hl} days (production)",
            marker={"size": 10, "color": c["series2"]},
            hovertemplate="%{y}<br>%{x:.1%}<extra></extra>",
        )
    )  # fmt: skip
    if hl != default_hl:
        fig.add_trace(
            go.Scatter(
                x=df["selected"], y=df["name"], mode="markers", name=f"{hl} days",
                marker=dot(c, 10),
                hovertemplate="%{y}<br>%{x:.1%}<extra></extra>",
            )
        )  # fmt: skip
    chart(style(fig, c, height=520, x_pct=True), "hl")
    moved = (cur["pipeline_rank"] - base["pipeline_rank"]).abs()
    st.caption(
        f"At {hl} days, {int((moved > 0).sum())} of {len(moved)} campaigns change rank; the "
        f"largest move is {int(moved.max())} places."
    )

    st.subheader("Attribution cutoff")
    st.caption(
        "Which touches may take credit: only those before the opportunity was created "
        "(production: they could have influenced pipeline creation), or every touch up to the "
        "close date ('influence through close'). Switching rebuilds the attribution models with "
        "dbt on a copy of the warehouse (about a minute the first time, then cached)."
    )
    cutoff = st.segmented_control(
        "Cutoff",
        ["opportunity_created", "close"],
        default=dbt_vars["attribution_cutoff"],
        format_func=lambda v: {"opportunity_created": "opportunity created", "close": "close"}[v],
        key="cutoff",
    )
    if cutoff and cutoff != dbt_vars["attribution_cutoff"]:
        if st.button("Build what-if with dbt", key="build_cutoff", type="primary"):
            with st.spinner("dbt run --select int_opportunity_touches+ on a copy..."):
                st.session_state["cutoff_db"] = str(whatif(db, attribution_cutoff=cutoff))
        if "cutoff_db" in st.session_state:
            other = Path(st.session_state["cutoff_db"])
            a = load(db, "evaluation")[["model", "share_error_tvd"]]
            b = load(other, "evaluation")[["model", "share_error_tvd"]]
            m = a.merge(b, on="model", suffixes=("_created", "_close"))
            m = m.sort_values("share_error_tvd_created", ascending=False)
            fig = go.Figure(
                [
                    go.Bar(y=m["model"], x=m["share_error_tvd_created"], orientation="h",
                           name="cutoff: opportunity created", marker_color=c["series2"]),
                    go.Bar(y=m["model"], x=m["share_error_tvd_close"], orientation="h",
                           name="cutoff: close", marker_color=c["series1"]),
                ]
            )  # fmt: skip
            fig.update_layout(barmode="group", bargap=0.25, bargroupgap=0.08)
            fig.update_xaxes(title="share error vs truth (lower is better)")
            chart(style(fig, c, height=420, x_pct=True), "cutoff_chart")
            st.caption(
                "Crediting touches after the opportunity exists rewards campaigns that touch "
                "leads already in the pipeline: in this simulation, such touches cannot have "
                "caused the opportunity."
            )


def budget(db: Path, c: dict, dbt_vars: dict) -> None:
    st.subheader("Budget reallocation scenarios")
    st.caption(
        "Move part of the budget of each model's bottom-quartile campaigns (by expected-revenue "
        "ROI) to its top quartile, then measure the projected pipeline change with every "
        "model and with the TRUE incremental pipeline. Pipeline is assumed to scale with "
        "budget ^ elasticity. Logic: dbt model `fct_budget_reallocation_scenarios`."
    )
    col1, col2 = st.columns(2)
    share = col1.slider(
        "Share of bottom-quartile budget moved", 0.05, 0.5,
        float(dbt_vars["reallocation_share"]), 0.05,
    )  # fmt: skip
    elasticity = col2.slider(
        "Budget elasticity of pipeline",
        0.1,
        1.0,
        float(dbt_vars["budget_response_elasticity"]),
        0.1,
    )
    source = db
    changed = (
        abs(share - float(dbt_vars["reallocation_share"])) > 1e-9
        or abs(elasticity - float(dbt_vars["budget_response_elasticity"])) > 1e-9
    )
    if changed:
        with st.spinner("dbt run --select fct_budget_reallocation_scenarios on a copy..."):
            source = whatif(
                db,
                reallocation_share=round(share, 4),
                budget_response_elasticity=round(elasticity, 4),
            )
    df = load(source, "budget_scenarios")
    self_measured = df[df["decision_model"] == df["evaluation_basis"]].set_index("model")
    truth = df[df["evaluation_basis"] == "ground_truth"].set_index("model")
    order = truth.sort_values("projected_pipeline_change_pct").index
    fig = go.Figure(
        [
            go.Bar(
                y=order, x=self_measured.loc[order, "projected_pipeline_change_pct"],
                orientation="h", name="as the deciding model measures it",
                marker_color=c["series2"],
                hovertemplate="%{y}: %{x:.1%}<extra>self-measured</extra>",
            ),
            go.Bar(
                y=order, x=truth.loc[order, "projected_pipeline_change_pct"], orientation="h",
                name="true incremental pipeline", marker_color=c["series1"],
                hovertemplate="%{y}: %{x:.1%}<extra>ground truth</extra>",
            ),
        ]
    )  # fmt: skip
    fig.update_layout(barmode="group", bargap=0.25, bargroupgap=0.08)
    fig.update_xaxes(title="projected pipeline change")
    chart(style(fig, c, height=440, x_pct=True), "budget")
    st.caption(
        "Read across a row: a model that promises more than the truth delivers would move "
        "money into campaigns that are credited but not incremental."
    )
    with st.expander("All scenarios (decision model x evaluation basis)"):
        table(df)


def campaign_detail(db: Path, c: dict) -> None:
    sc = load(db, "scorecard")
    name = st.selectbox("Campaign", sc["campaign_name"].tolist(), key="campaign")
    row = sc[sc["campaign_name"] == name].iloc[0]
    cols = st.columns(4)
    cols[0].metric("Budget", usd(row["budget_usd"]))
    cols[1].metric("Leads touched", f"{row['leads_count']:,.0f}")
    cols[2].metric("Opportunities (funnel)", f"{row['funnel_opportunities']:,.0f}")
    cols[3].metric(
        "Profitable under", f"{row['profitable_models']} of {row['attribution_models']} models"
    )
    st.caption(f"{row['channel']} · ROI robustness: {row['roi_robustness']}")
    roi = load(db, "roi")
    r = roi[roi["campaign_name"] == name].sort_values("expected_revenue_roi")
    truth = load(db, "credit_vs_truth")
    fig = go.Figure(
        go.Bar(
            x=r["pipeline_share"], y=r["model"], orientation="h", marker_color=c["series1"],
            hovertemplate="%{y}: %{x:.1%} of credited pipeline<extra></extra>",
        )
    )  # fmt: skip
    if not truth.empty:
        cid = int(row["campaign_id"])
        t = truth[truth["campaign_id"] == cid]["true_pipeline_share"]
        if len(t):
            fig.add_vline(
                x=float(t.iloc[0]), line_dash="dot", line_color=c["ref"],
                annotation_text=f"true share {float(t.iloc[0]):.1%}",
            )  # fmt: skip
    chart(style(fig, c, height=330, x_pct=True), "detail")
    table(
        r[["model", "credited_opportunities", "credited_pipeline_usd", "credited_won_revenue_usd",
           "expected_revenue_roi", "expected_roi_rank"]]
    )  # fmt: skip
    funnel = load(db, "funnel")
    f = funnel[funnel["campaign_name"] == name]
    st.caption(
        "Funnel of leads touched by the campaign (not attribution: a lead counts once per "
        "campaign it touched)."
    )
    table(
        f[["leads_count", "mql_count", "opportunity_count", "won_count", "lead_to_mql_rate",
           "mql_to_opp_rate", "opp_to_won_rate"]]
    )  # fmt: skip
    boot = load(db, "bootstrap_roi")
    if not boot.empty:
        b = boot[boot["campaign_id"] == int(row["campaign_id"])]
        st.caption("Bootstrap 90% intervals for this campaign's expected-revenue ROI by model:")
        table(b)


def uncertainty(db: Path, c: dict, model: str) -> None:
    roi_boot = load(db, "bootstrap_roi")
    shares = load(db, "bootstrap")
    if roi_boot.empty and shares.empty:
        st.info("Run `make analysis` to compute bootstrap intervals and simulation stability.")
        return
    if not roi_boot.empty:
        st.subheader(f"Expected-revenue ROI with 90% bootstrap intervals: {MODEL_LABELS[model]}")
        st.caption(
            "Leads resampled with replacement, each with its journey and deal (Markov refit "
            "per resample). The interval shows how much a campaign's ROI could move from "
            "sampling noise alone; overlapping intervals mean the ranking between those "
            "campaigns is not established. It says nothing about whether the credit is "
            "causal. The intervals are too narrow: in a coverage study a nominal 90% "
            "interval held 68-76% of the time for ROI. Hollow points rest on fewer than "
            f"{MIN_DEALS_FOR_INTERVAL} credited deals: read their intervals as a rough "
            "guide only. The hover also shows the share of resamples in which the campaign "
            "is profitable (a bootstrap proportion, not a probability that it IS profitable)."
        )
        b = roi_boot[roi_boot["attribution_model"] == model].sort_values("roi_point")
        few = b["credited_opportunities"].fillna(0) < MIN_DEALS_FOR_INTERVAL
        fig = go.Figure(
            [
                go.Scatter(
                    x=b["roi_p05"], y=b["campaign_name"], mode="markers",
                    marker={"size": 1, "color": "rgba(0,0,0,0)"}, showlegend=False,
                    error_x={
                        "type": "data", "symmetric": False, "color": c["muted"], "thickness": 2,
                        "width": 0, "array": b["roi_p95"] - b["roi_p05"],
                        "arrayminus": [0] * len(b),
                    },
                    hoverinfo="skip",
                ),
                go.Scatter(
                    x=b["roi_point"], y=b["campaign_name"], mode="markers", name="point estimate",
                    marker={
                        "size": 10,
                        "color": ["rgba(0,0,0,0)" if f else c["series1"] for f in few],
                        "line": {"width": 2, "color": c["series1"]},
                    },
                    customdata=b[["roi_p05", "roi_p95", "boot_frac_roi_positive",
                                  "credited_opportunities"]],
                    hovertemplate="<b>%{y}</b><br>ROI %{x:.0%} (90% interval "
                    "%{customdata[0]:.0%} to %{customdata[1]:.0%})<br>ROI > 0 in "
                    "%{customdata[2]:.0%} of resamples<br>%{customdata[3]} credited deals"
                    "<extra></extra>",
                    showlegend=False,
                ),
            ]
        )  # fmt: skip
        fig.add_vline(x=0, line_color=c["ref"], line_width=1)
        chart(style(fig, c, height=max(420, 20 * len(b)), x_pct=True), "boot")
        if few.any():
            st.caption(
                f"{int(few.sum())} of {len(b)} campaigns have fewer than "
                f"{MIN_DEALS_FOR_INTERVAL} credited deals under {MODEL_LABELS[model]}."
            )
        with st.expander("Table view"):
            table(b.assign(few_deals=few))
    stab = load(db, "stability")
    if not stab.empty:
        st.subheader("Ranking stability across repeated simulations")
        table(stab)
    rob = load(db, "robustness")
    if not rob.empty:
        st.subheader("Robustness scenarios")
        table(rob)


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------


def main() -> None:
    st.set_page_config(page_title="Campaign attribution", layout="wide")
    db = _db_path()
    st.title("Campaign attribution")
    if not db.exists():
        st.error(
            f"No warehouse at {db}. Build one with `make warehouse build` (or "
            "`make demo`), or pass `-- --db path/to/warehouse.duckdb`."
        )
        st.stop()
    try:
        load(db, "headline")
    except Exception as err:  # a warehouse without the marts
        st.error(f"{db} has no built marts ({err}). Run `make build` first.")
        st.stop()
    c = _theme()
    dbt_vars = _dbt_vars()
    st.caption(
        f"Warehouse `{db.name}` · synthetic CRM data · attribution is descriptive, not causal "
        "(see *Limitations*)."
    )
    model = st.selectbox(
        "Attribution model highlighted in the charts",
        list(MODEL_LABELS),
        index=list(MODEL_LABELS).index("time_decay"),
        format_func=MODEL_LABELS.get,
        key="model",
    )
    labels = ["Overview", "Compare models", "ROI", "Model-dependent", "Channels & types",
              "Sensitivity", "Budget", "Campaign", "Uncertainty", "Limitations"]  # fmt: skip
    # Deep links: ?tab=ROI opens that tab.
    requested = st.query_params.get("tab")
    tabs = st.tabs(labels, default=requested if requested in labels else None)
    with tabs[0]:
        overview(db, c)
    with tabs[1]:
        compare_models(db, c, model)
    with tabs[2]:
        roi_rankings(db, c, model)
    with tabs[3]:
        model_dependent(db, c, model)
    with tabs[4]:
        channels(db, c, model)
    with tabs[5]:
        sensitivity(db, c, dbt_vars)
    with tabs[6]:
        budget(db, c, dbt_vars)
    with tabs[7]:
        campaign_detail(db, c)
    with tabs[8]:
        uncertainty(db, c, model)
    with tabs[9]:
        st.markdown(LIMITATIONS)


main()
