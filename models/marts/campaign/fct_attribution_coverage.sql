{#
  How much of the pipeline attribution can explain, by opportunity
  outcome. An opportunity is unattributed when its lead has no recorded
  campaign touch on or before its attribution date: sales-sourced
  (outbound) deals, and deals whose touches were lost by tracking or have
  not synced yet. Their pipeline is real but belongs to no campaign, so
  campaign-level totals are reconciled against
  attributed + unattributed = total (tests/assert_campaign_roi_reconciles.sql).
#}

with opportunities as (
    select
        o.opportunity_id,
        o.amount_usd,
        case
            when not o.is_closed then 'open'
            when o.is_won then 'won'
            else 'lost'
        end as outcome,
        o.opportunity_id in (
            select t.opportunity_id from {{ ref('int_opportunity_touches') }} as t
        ) as is_attributed
    from {{ ref('stg_opportunities') }} as o
),

outcomes as (
    select 'open' as outcome
    union all
    select 'won'
    union all
    select 'lost'
)

select
    oc.outcome,
    count(o.opportunity_id) as opportunities,
    count(o.opportunity_id) filter (where o.is_attributed) as attributed_opportunities,
    count(o.opportunity_id) filter (where not o.is_attributed) as unattributed_opportunities,
    coalesce(sum(o.amount_usd), 0) as pipeline_usd,
    coalesce(sum(o.amount_usd) filter (where o.is_attributed), 0) as attributed_pipeline_usd,
    coalesce(sum(o.amount_usd) filter (where not o.is_attributed), 0)
        as unattributed_pipeline_usd,
    sum(o.amount_usd) filter (where not o.is_attributed)
    / nullif(sum(o.amount_usd), 0) as unattributed_pipeline_share
from outcomes as oc
left join opportunities as o on oc.outcome = o.outcome
group by oc.outcome
