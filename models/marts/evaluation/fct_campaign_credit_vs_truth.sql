{#
  SIMULATION ONLY. Each campaign's share of credited pipeline under every
  attribution model next to its share of TRUE incremental pipeline (from
  the generator's counterfactual replays). Positive share_error means the
  model over-credits the campaign. A real CRM cannot produce this table;
  it is what makes the attribution models testable in this project.
#}

with credited as (
    select
        campaign_id,
        campaign_name,
        channel,
        attribution_model,
        pipeline_share_of_model as credited_pipeline_share,
        rank() over (
            partition by attribution_model order by credited_pipeline_usd desc
        ) as credited_rank
    from {{ ref('fct_campaign_attribution_roi') }}
),

truth as (
    select
        campaign_id,
        true_incremental_pipeline_usd,
        true_incremental_pipeline_usd
        / nullif(sum(true_incremental_pipeline_usd) over (), 0) as true_pipeline_share,
        rank() over (order by true_incremental_pipeline_usd desc) as true_rank
    from {{ source('simulation', 'sim_campaign_ground_truth') }}
)

select
    c.campaign_id,
    c.campaign_name,
    c.channel,
    c.attribution_model,
    c.credited_pipeline_share,
    t.true_pipeline_share,
    c.credited_pipeline_share - t.true_pipeline_share as share_error,
    c.credited_rank,
    t.true_rank
from credited as c
inner join truth as t on c.campaign_id = t.campaign_id
