{#
  Campaign performance under every attribution model: one row per
  campaign per attribution model. Every campaign appears under every
  model, with zeros where it earned no credit, so models can be compared
  like for like.

  Metric definitions (all "credited" values are fractional, from
  attribution credit):

    credited_opportunities     sum of credit across the campaign's touches
                               (e.g. 0.5 = half an opportunity)
    credited_pipeline_usd      credited amount over ALL opportunities
                               (open + closed won + closed lost)
      = credited_open_pipeline_usd
      + credited_won_revenue_usd
      + credited_lost_pipeline_usd
    credited_won_revenue_usd   credited amount over closed-won deals only:
                               the only realized revenue
    credited_expected_revenue_usd
                               won revenue + open pipeline weighted by the
                               stage win probability (seed
                               opportunity_stage_probabilities). Corrects the
                               bias against recent campaigns whose deals are
                               still open; it is a forecast, not revenue.
    cost_per_credited_opportunity_usd  budget / credited_opportunities
    cost_per_credited_won_deal_usd     budget / credited_won_deals
    pipeline_to_budget_ratio   credited_pipeline_usd / budget
                               (pipeline is NOT revenue; it includes open
                               and lost deals)
    won_revenue_roi            (credited_won_revenue_usd - budget) / budget
                               Revenue-based (ignores margin); understates
                               campaigns whose deals are still open.
    expected_revenue_roi       (credited_expected_revenue_usd - budget) / budget
    credited_win_rate          credited won deals / credited closed deals
    pipeline_share_of_model    the campaign's share of all credited
                               pipeline under this attribution model
    expected_revenue_rank      rank by credited expected revenue within
                               the model (1 = highest)
    expected_roi_rank          rank by expected_revenue_roi within the
                               model (1 = best; campaigns with no budget
                               have NULL ROI and rank last)

  budget_usd is the campaign's current budget, used as its cost. It
  repeats on each of the campaign's rows (one per model), so never sum
  budget across attribution models. Ratios return NULL when their
  denominator is zero.
#}

with credits as (
    select
        c.*,
        coalesce(p.win_probability, 0) as win_probability
    from {{ ref('fct_attribution_credits') }} as c
    left join {{ ref('opportunity_stage_probabilities') }} as p on c.stage = p.stage
),

campaigns as (
    select
        campaign_id,
        campaign_name,
        channel,
        channel_group,
        campaign_type,
        budget_usd
    from {{ ref('stg_campaigns') }}
),

attribution_models as (
    {% for model_name in attribution_models() %}
        select cast('{{ model_name }}' as varchar) as attribution_model
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

campaign_credit as (
    select
        campaign_id,
        attribution_model,
        sum(credit) as credited_opportunities,
        sum(credit) filter (where is_won) as credited_won_deals,
        sum(credit) filter (where is_closed) as credited_closed_deals,
        sum(credited_amount) as credited_pipeline_usd,
        sum(credited_amount) filter (where not is_closed)
            as credited_open_pipeline_usd,
        sum(credited_amount) filter (where is_won) as credited_won_revenue_usd,
        sum(credited_amount) filter (where is_closed and not is_won)
            as credited_lost_pipeline_usd,
        sum(credited_amount * win_probability) as credited_expected_revenue_usd
    from credits
    group by campaign_id, attribution_model
),

campaign_model_grid as (
    select
        c.campaign_id,
        c.campaign_name,
        c.channel,
        c.channel_group,
        c.campaign_type,
        c.budget_usd,
        m.attribution_model,
        coalesce(cc.credited_opportunities, 0) as credited_opportunities,
        coalesce(cc.credited_won_deals, 0) as credited_won_deals,
        coalesce(cc.credited_closed_deals, 0) as credited_closed_deals,
        coalesce(cc.credited_pipeline_usd, 0) as credited_pipeline_usd,
        coalesce(cc.credited_open_pipeline_usd, 0) as credited_open_pipeline_usd,
        coalesce(cc.credited_won_revenue_usd, 0) as credited_won_revenue_usd,
        coalesce(cc.credited_lost_pipeline_usd, 0) as credited_lost_pipeline_usd,
        coalesce(cc.credited_expected_revenue_usd, 0) as credited_expected_revenue_usd
    from campaigns as c
    cross join attribution_models as m
    left join campaign_credit as cc
        on
            c.campaign_id = cc.campaign_id
            and m.attribution_model = cc.attribution_model
),

metrics as (
    select
        *,
        budget_usd / nullif(credited_opportunities, 0)
            as cost_per_credited_opportunity_usd,
        budget_usd / nullif(credited_won_deals, 0) as cost_per_credited_won_deal_usd,
        credited_pipeline_usd / nullif(budget_usd, 0) as pipeline_to_budget_ratio,
        (credited_won_revenue_usd - budget_usd) / nullif(budget_usd, 0)
            as won_revenue_roi,
        (credited_expected_revenue_usd - budget_usd) / nullif(budget_usd, 0)
            as expected_revenue_roi,
        credited_won_deals / nullif(credited_closed_deals, 0) as credited_win_rate,
        credited_pipeline_usd
        / nullif(sum(credited_pipeline_usd) over (partition by attribution_model), 0)
            as pipeline_share_of_model
    from campaign_model_grid
)

select
    campaign_id,
    campaign_name,
    channel,
    channel_group,
    campaign_type,
    attribution_model,
    budget_usd,
    credited_opportunities,
    credited_won_deals,
    credited_pipeline_usd,
    credited_open_pipeline_usd,
    credited_won_revenue_usd,
    credited_lost_pipeline_usd,
    credited_expected_revenue_usd,
    cost_per_credited_opportunity_usd,
    cost_per_credited_won_deal_usd,
    pipeline_to_budget_ratio,
    won_revenue_roi,
    expected_revenue_roi,
    credited_win_rate,
    pipeline_share_of_model,
    rank() over (
        partition by attribution_model
        order by credited_expected_revenue_usd desc
    ) as expected_revenue_rank,
    rank() over (
        partition by attribution_model
        order by expected_revenue_roi desc nulls last
    ) as expected_roi_rank
from metrics
