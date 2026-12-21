{#
  One row per campaign: the business-facing summary. Combines
  performance across all attribution models with funnel volume and flags
  the campaigns that need a decision.

  Model-robustness (expected-revenue ROI across the attribution models):
    profitable_models / attribution_models  how many models show ROI > 0
    roi_robustness   'profitable under every model'
                     'unprofitable under every model'
                     'model-dependent'  (the verdict depends on the model:
                                         do not act on any single model)
                     'no budget'        (ROI undefined)
    revenue_rank_spread  worst minus best expected-revenue rank across models

  Consensus metrics are the mean across models: a pragmatic central
  estimate, not a better model.

  Segment flags (quartiles across campaigns):
    is_high_pipeline_low_win  pipeline share in the top quartile but
                              win rate in the bottom quartile
    is_efficient_low_volume   expected ROI in the top quartile but credited
                              opportunities below the median
    is_volume_without_value   lead volume in the top quartile but
                              lead-to-opportunity rate in the bottom quartile
#}

with roi as (
    select * from {{ ref('fct_campaign_attribution_roi') }}
),

across_models as (
    select
        campaign_id,
        any_value(campaign_name) as campaign_name,
        any_value(channel) as channel,
        any_value(channel_group) as channel_group,
        any_value(budget_usd) as budget_usd,
        count(*) as attribution_models,
        count(*) filter (where expected_revenue_roi > 0) as profitable_models,
        min(expected_revenue_roi) as min_expected_revenue_roi,
        max(expected_revenue_roi) as max_expected_revenue_roi,
        min(expected_revenue_rank) as best_expected_revenue_rank,
        max(expected_revenue_rank) as worst_expected_revenue_rank,
        avg(credited_opportunities) as consensus_credited_opportunities,
        avg(credited_pipeline_usd) as consensus_credited_pipeline_usd,
        avg(credited_expected_revenue_usd) as consensus_expected_revenue_usd,
        avg(pipeline_share_of_model) as consensus_pipeline_share,
        min(pipeline_share_of_model) as min_pipeline_share,
        max(pipeline_share_of_model) as max_pipeline_share,
        avg(credited_win_rate) as consensus_win_rate,
        any_value(pipeline_share_of_model) filter (where attribution_model = 'markov')
            as markov_pipeline_share,
        any_value(pipeline_share_of_model) filter (where attribution_model = 'last_touch')
            as last_touch_pipeline_share,
        any_value(pipeline_share_of_model) filter (where attribution_model = 'first_touch')
            as first_touch_pipeline_share
    from roi
    group by campaign_id
),

funnel as (
    select
        campaign_id,
        leads_count,
        opportunity_count,
        opportunity_count / nullif(leads_count, 0) as lead_to_opportunity_rate
    from {{ ref('fct_campaign_funnel') }}
),

combined as (
    select
        a.*,
        f.leads_count,
        f.opportunity_count as funnel_opportunities,
        f.lead_to_opportunity_rate,
        (a.consensus_expected_revenue_usd - a.budget_usd) / nullif(a.budget_usd, 0)
            as consensus_expected_revenue_roi
    from across_models as a
    left join funnel as f on a.campaign_id = f.campaign_id
),

thresholds as (
    select
        quantile_cont(consensus_pipeline_share, 0.75) as pipeline_share_p75,
        quantile_cont(consensus_win_rate, 0.25) as win_rate_p25,
        quantile_cont(consensus_expected_revenue_roi, 0.75) as roi_p75,
        quantile_cont(consensus_credited_opportunities, 0.5) as opportunities_p50,
        quantile_cont(leads_count, 0.75) as leads_p75,
        quantile_cont(lead_to_opportunity_rate, 0.25) as lead_to_opp_p25
    from combined
)

select
    c.campaign_id,
    c.campaign_name,
    c.channel,
    c.channel_group,
    c.budget_usd,
    c.leads_count,
    c.funnel_opportunities,
    c.lead_to_opportunity_rate,
    c.consensus_credited_opportunities,
    c.consensus_credited_pipeline_usd,
    c.consensus_expected_revenue_usd,
    c.consensus_expected_revenue_roi,
    c.consensus_pipeline_share,
    c.consensus_win_rate,
    c.min_pipeline_share,
    c.max_pipeline_share,
    c.first_touch_pipeline_share,
    c.last_touch_pipeline_share,
    c.markov_pipeline_share,
    c.attribution_models,
    c.profitable_models,
    c.min_expected_revenue_roi,
    c.max_expected_revenue_roi,
    c.best_expected_revenue_rank,
    c.worst_expected_revenue_rank,
    c.worst_expected_revenue_rank - c.best_expected_revenue_rank as revenue_rank_spread,
    case
        when c.budget_usd is null or c.budget_usd = 0 then 'no budget'
        when c.profitable_models = c.attribution_models then 'profitable under every model'
        when c.profitable_models = 0 then 'unprofitable under every model'
        else 'model-dependent'
    end as roi_robustness,
    coalesce(
        c.consensus_pipeline_share >= t.pipeline_share_p75
        and c.consensus_win_rate <= t.win_rate_p25,
        false
    ) as is_high_pipeline_low_win,
    coalesce(
        c.consensus_expected_revenue_roi >= t.roi_p75
        and c.consensus_credited_opportunities < t.opportunities_p50,
        false
    ) as is_efficient_low_volume,
    coalesce(
        c.leads_count >= t.leads_p75
        and c.lead_to_opportunity_rate <= t.lead_to_opp_p25,
        false
    ) as is_volume_without_value
from combined as c
cross join thresholds as t
