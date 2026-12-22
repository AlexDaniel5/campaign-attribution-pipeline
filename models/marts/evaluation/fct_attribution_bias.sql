{#
  SIMULATION ONLY. Do attribution models systematically favour some kinds
  of campaign? Each model's share of credited pipeline per channel, channel
  group and campaign type, next to that group's share of TRUE incremental
  pipeline (the generator's counterfactual replays).

  share_error > 0: the model gives the group more credit than it caused.
  credit_to_truth_ratio: 1.5 means 50% over-credited. Positional rules
  (first touch, last touch) are expected to favour the channels that
  usually open or close journeys whatever their causal effect; whether the
  bias is systematic rather than noise is tested across seeds by
  campaign_attribution.analysis (stability study).
#}

with campaigns as (
    select
        campaign_id,
        channel,
        channel_group,
        campaign_type
    from {{ ref('stg_campaigns') }}
),

per_campaign as (
    select
        v.attribution_model,
        v.credited_pipeline_share,
        v.true_pipeline_share,
        c.channel,
        c.channel_group,
        c.campaign_type
    from {{ ref('fct_campaign_credit_vs_truth') }} as v
    inner join campaigns as c on v.campaign_id = c.campaign_id
),

stacked as (
    select
        'channel' as dimension,
        channel as dimension_value,
        attribution_model,
        credited_pipeline_share,
        true_pipeline_share
    from per_campaign
    union all
    select
        'channel_group' as dimension,
        channel_group as dimension_value,
        attribution_model,
        credited_pipeline_share,
        true_pipeline_share
    from per_campaign
    union all
    select
        'campaign_type' as dimension,
        campaign_type as dimension_value,
        attribution_model,
        credited_pipeline_share,
        true_pipeline_share
    from per_campaign
),

grouped as (
    select
        dimension,
        dimension_value,
        attribution_model,
        count(*) as campaigns,
        coalesce(sum(credited_pipeline_share), 0) as credited_share,
        sum(true_pipeline_share) as true_share
    from stacked
    group by dimension, dimension_value, attribution_model
)

select
    dimension,
    dimension_value,
    attribution_model,
    campaigns,
    credited_share,
    true_share,
    credited_share - true_share as share_error,
    credited_share / nullif(true_share, 0) as credit_to_truth_ratio
from grouped
