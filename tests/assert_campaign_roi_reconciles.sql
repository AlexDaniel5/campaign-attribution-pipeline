-- The campaign ROI mart plus the unattributed pipeline must account for
-- all pipeline and revenue exactly once per attribution model:
--   * sum of credited_pipeline_usd    + unattributed pipeline = total pipeline
--   * sum of credited_won_revenue_usd + unattributed won      = total closed-won
--   * every row's open + won + lost pipeline = its credited pipeline
--   * every attribution model and every campaign is present
-- and fct_attribution_coverage must itself reconcile to the opportunities.
with by_model as (
    select
        attribution_model,
        count(*) as campaign_rows,
        sum(credited_pipeline_usd) as credited_pipeline,
        sum(credited_won_revenue_usd) as credited_won_revenue,
        max(abs(
            credited_open_pipeline_usd
            + credited_won_revenue_usd
            + credited_lost_pipeline_usd
            - credited_pipeline_usd
        )) as max_split_error
    from {{ ref('fct_campaign_attribution_roi') }}
    group by attribution_model
),

expected_models as (
    {% for model_name in attribution_models() %}
        select '{{ model_name }}' as attribution_model
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

totals as (
    select
        count(*) as total_opportunities,
        coalesce(sum(amount_usd), 0) as total_pipeline,
        coalesce(sum(amount_usd) filter (where is_won), 0) as total_won_revenue
    from {{ ref('stg_opportunities') }}
),

coverage as (
    select
        sum(opportunities) as opportunities,
        sum(attributed_opportunities + unattributed_opportunities) as split_opportunities,
        sum(attributed_pipeline_usd + unattributed_pipeline_usd) as split_pipeline,
        sum(unattributed_pipeline_usd) as unattributed_pipeline,
        coalesce(sum(unattributed_pipeline_usd) filter (where outcome = 'won'), 0)
            as unattributed_won_revenue
    from {{ ref('fct_attribution_coverage') }}
),

campaign_count as (
    select count(*) as n_campaigns from {{ ref('stg_campaigns') }}
)

select
    e.attribution_model,
    b.campaign_rows,
    b.credited_pipeline,
    b.credited_won_revenue,
    b.max_split_error,
    cv.unattributed_pipeline
from expected_models as e
left join by_model as b on e.attribution_model = b.attribution_model
cross join totals as t
cross join coverage as cv
cross join campaign_count as cc
where
    b.attribution_model is null
    or b.campaign_rows != cc.n_campaigns
    or abs(b.credited_pipeline + cv.unattributed_pipeline - t.total_pipeline) > 0.01
    or abs(b.credited_won_revenue + cv.unattributed_won_revenue - t.total_won_revenue) > 0.01
    or b.max_split_error > 0.01
    or cv.opportunities != t.total_opportunities
    or cv.split_opportunities != t.total_opportunities
    or abs(cv.split_pipeline - t.total_pipeline) > 0.01
