{#
  Channel-level performance under each attribution model: campaign
  metrics rolled up to channel (and channel_group). Budget is summed
  across the channel's campaigns WITHIN one attribution model, which is
  valid; never sum across models.
#}

select
    channel_group,
    channel,
    attribution_model,
    count(*) as campaigns,
    sum(budget_usd) as budget_usd,
    sum(credited_opportunities) as credited_opportunities,
    sum(credited_pipeline_usd) as credited_pipeline_usd,
    sum(credited_won_revenue_usd) as credited_won_revenue_usd,
    sum(credited_expected_revenue_usd) as credited_expected_revenue_usd,
    sum(budget_usd) / nullif(sum(credited_opportunities), 0)
        as cost_per_credited_opportunity_usd,
    (sum(credited_expected_revenue_usd) - sum(budget_usd)) / nullif(sum(budget_usd), 0)
        as expected_revenue_roi,
    sum(pipeline_share_of_model) as pipeline_share_of_model
from {{ ref('fct_campaign_attribution_roi') }}
group by channel_group, channel, attribution_model
