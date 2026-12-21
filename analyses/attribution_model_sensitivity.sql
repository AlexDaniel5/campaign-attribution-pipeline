-- How much does the choice of attribution model change which campaigns
-- look best? Ranks every campaign by credited won revenue under each
-- model and reports the best and worst rank it achieves. A large
-- rank_spread means the campaign's apparent performance depends heavily
-- on the model, so budget decisions about it should not rest on any
-- single model.
--
-- Compile with `dbt compile --select attribution_model_sensitivity` and
-- run the SQL in target/compiled/ against the warehouse.

with ranked as (
    select
        campaign_id,
        campaign_name,
        attribution_model,
        credited_won_revenue_usd,
        won_revenue_roi,
        rank() over (
            partition by attribution_model
            order by credited_won_revenue_usd desc
        ) as revenue_rank
    from {{ ref('fct_campaign_attribution_roi') }}
)

select
    campaign_id,
    campaign_name,
    min(revenue_rank) as best_rank,
    max(revenue_rank) as worst_rank,
    max(revenue_rank) - min(revenue_rank) as rank_spread,
    min(credited_won_revenue_usd) as min_credited_won_revenue_usd,
    max(credited_won_revenue_usd) as max_credited_won_revenue_usd,
    min(won_revenue_roi) as min_won_revenue_roi,
    max(won_revenue_roi) as max_won_revenue_roi
from ranked
group by campaign_id, campaign_name
order by rank_spread desc, campaign_id asc
