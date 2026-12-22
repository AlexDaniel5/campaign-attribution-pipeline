"""Read-only queries behind the dashboard (dashboard/app.py).

Every number the dashboard shows comes from a dbt mart; this module only
selects and reshapes. It does not depend on Streamlit, so it is tested on
its own (python_tests/test_dashboard.py).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

MODEL_LABELS = {
    "first_touch": "First touch",
    "last_touch": "Last touch",
    "linear": "Linear",
    "time_decay": "Time decay",
    "u_shaped": "U-shaped",
    "w_shaped": "W-shaped",
    "markov": "Markov",
}


@dataclass(frozen=True)
class Warehouse:
    path: Path

    def q(self, sql: str, params: list | None = None) -> pd.DataFrame:
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            return con.execute(sql, params or []).df()
        finally:
            con.close()

    def has(self, schema: str, table: str) -> bool:
        return bool(
            self.q(
                "select count(*) as n from information_schema.tables "
                "where table_schema = ? and table_name = ?",
                [schema, table],
            )["n"][0]
        )

    # -- overview -----------------------------------------------------------

    def headline(self) -> dict[str, float]:
        cov = self.q(
            "select sum(opportunities) as opportunities, sum(pipeline_usd) as pipeline_usd, "
            "sum(unattributed_pipeline_usd) / nullif(sum(pipeline_usd), 0) as unattributed_share "
            "from marts.fct_attribution_coverage"
        ).iloc[0]
        won = self.q(
            "select sum(amount_usd) filter (where is_won) as won_usd, "
            "sum(amount_usd) filter (where is_closed) as closed_usd "
            "from staging.stg_opportunities"
        ).iloc[0]
        budget = self.q("select sum(budget_usd) as budget from staging.stg_campaigns").iloc[0]
        as_of = self.q("select max(_extract_date) as d from raw.raw_opportunities").iloc[0]
        return {
            "opportunities": float(cov["opportunities"]),
            "pipeline_usd": float(cov["pipeline_usd"]),
            "unattributed_share": float(cov["unattributed_share"]),
            "won_usd": float(won["won_usd"] or 0),
            "budget_usd": float(budget["budget"]),
            "as_of": as_of["d"],
        }

    def evaluation(self) -> pd.DataFrame:
        if not self.has("marts", "fct_attribution_model_evaluation"):
            return pd.DataFrame()
        df = self.q("select * from marts.fct_attribution_model_evaluation order by accuracy_rank")
        df["model"] = df["attribution_model"].map(MODEL_LABELS)
        return df

    # -- campaigns ------------------------------------------------------------

    def roi(self) -> pd.DataFrame:
        df = self.q(
            "select r.*, coalesce(r.pipeline_share_of_model, 0) as pipeline_share "
            "from marts.fct_campaign_attribution_roi as r"
        )
        df["model"] = df["attribution_model"].map(MODEL_LABELS)
        return df

    def credit_vs_truth(self) -> pd.DataFrame:
        if not self.has("marts", "fct_campaign_credit_vs_truth"):
            return pd.DataFrame()
        return self.q("select * from marts.fct_campaign_credit_vs_truth")

    def scorecard(self) -> pd.DataFrame:
        return self.q("select * from marts.fct_campaign_scorecard order by campaign_id")

    def funnel(self) -> pd.DataFrame:
        return self.q("select * from marts.fct_campaign_funnel order by campaign_id")

    def model_dependent(self) -> pd.DataFrame:
        """Campaigns profitable under some models and unprofitable under others."""
        return self.q(
            "select * from marts.fct_campaign_scorecard "
            "where profitable_models > 0 and profitable_models < attribution_models "
            "order by revenue_rank_spread desc, campaign_id"
        )

    def bias(self, dimension: str) -> pd.DataFrame:
        if not self.has("marts", "fct_attribution_bias"):
            return pd.DataFrame()
        df = self.q(
            "select * from marts.fct_attribution_bias where dimension = ? "
            "order by true_share desc, dimension_value, attribution_model",
            [dimension],
        )
        df["model"] = df["attribution_model"].map(MODEL_LABELS)
        return df

    def channels(self) -> pd.DataFrame:
        df = self.q("select * from marts.fct_channel_performance")
        df["model"] = df["attribution_model"].map(MODEL_LABELS)
        return df

    # -- sensitivity and scenarios ---------------------------------------------

    def half_life_grid(self) -> pd.DataFrame:
        return self.q(
            "select s.*, c.campaign_name, c.channel from marts.fct_time_decay_sensitivity s "
            "join staging.stg_campaigns c using (campaign_id)"
        )

    def budget_scenarios(self) -> pd.DataFrame:
        df = self.q("select * from marts.fct_budget_reallocation_scenarios")
        df["model"] = df["decision_model"].map(MODEL_LABELS).fillna(df["decision_model"])
        return df

    def concentration(self) -> pd.DataFrame:
        df = self.q("select * from marts.fct_revenue_concentration")
        df["model"] = df["attribution_model"].map(MODEL_LABELS)
        return df

    # -- uncertainty (optional analysis tables) -------------------------------

    def bootstrap(self) -> pd.DataFrame:
        if not self.has("analysis", "bootstrap_campaign_shares"):
            return pd.DataFrame()
        return self.q("select * from analysis.bootstrap_campaign_shares")

    def bootstrap_roi(self) -> pd.DataFrame:
        if not self.has("analysis", "bootstrap_campaign_roi"):
            return pd.DataFrame()
        return self.q("select * from analysis.bootstrap_campaign_roi")

    def robustness(self) -> pd.DataFrame:
        if not self.has("analysis", "robustness_scenarios"):
            return pd.DataFrame()
        return self.q("select * from analysis.robustness_scenarios")

    def stability(self) -> pd.DataFrame:
        if not self.has("analysis", "seed_stability"):
            return pd.DataFrame()
        return self.q("select * from analysis.seed_stability")
