/*
    fct_revenue_concentration
    -------------------------
    How concentrated credited pipeline and won revenue are across campaigns,
    per attribution model. One row per (attribution_model, measure), where
    measure is 'pipeline' or 'won_revenue'.

    Concentration is a property of the attribution model as much as of the
    business: last-touch piles credit on closers, linear spreads it. A
    budget decision that reads "three campaigns drive 60% of revenue" should
    say under which model.

    Metrics (over campaigns with positive credit under the model):
      hhi                      Herfindahl-Hirschman index, sum of squared
                               shares (1/N = perfectly even, 1 = one campaign)
      effective_campaigns      1 / hhi, the "equivalent number" of equally
                               sized campaigns
      top_1_share, top_3_share share held by the largest 1 and 3 campaigns
      campaigns_for_80_pct     fewest campaigns whose credit reaches 80%
      top_campaign_id/_name    the largest campaign
*/

with roi as (

    select * from {{ ref('fct_campaign_attribution_roi') }}

),

long_format as (

    select
        attribution_model,
        'pipeline' as measure,
        campaign_id,
        campaign_name,
        credited_pipeline_usd as credited_usd
    from roi
    union all
    select
        attribution_model,
        'won_revenue' as measure,
        campaign_id,
        campaign_name,
        credited_won_revenue_usd as credited_usd
    from roi

),

shares as (

    select
        attribution_model,
        measure,
        campaign_id,
        campaign_name,
        credited_usd,
        credited_usd
        / sum(credited_usd) over (partition by attribution_model, measure) as campaign_share,
        row_number() over (
            partition by attribution_model, measure
            order by credited_usd desc, campaign_id asc
        ) as share_rank
    from long_format
    where credited_usd > 0

),

cumulative as (

    select
        *,
        sum(campaign_share) over (
            partition by attribution_model, measure
            order by share_rank
            rows between unbounded preceding and current row
        ) as cumulative_share
    from shares

)

select
    attribution_model,
    measure,
    count(*) as campaigns_with_credit,
    sum(credited_usd) as credited_usd,
    sum(campaign_share * campaign_share) as hhi,
    1.0 / sum(campaign_share * campaign_share) as effective_campaigns,
    max(campaign_share) as top_1_share,
    sum(campaign_share) filter (where share_rank <= 3) as top_3_share,
    -- 1e-9 slack so a cumulative share of 0.7999999999 counts as 80%.
    min(share_rank) filter (where cumulative_share >= 0.8 - 1e-9) as campaigns_for_80_pct,
    arg_min(campaign_id, share_rank) as top_campaign_id,
    arg_min(campaign_name, share_rank) as top_campaign_name
from cumulative
group by attribution_model, measure
