{#
  Demand-generation funnel per campaign:

      lead -> MQL -> opportunity -> closed-won

  leads_count is every distinct lead the campaign touched. A lead only
  counts toward a later stage if the campaign touched it BEFORE it
  reached that stage, so a campaign gets no funnel credit for leads that
  were already MQLs (or already had an opportunity) when it reached them:

    MQL          is_mql and first campaign touch <= mql_date
    opportunity  reached MQL and an opportunity created on or after the
                 first campaign touch
    closed-won   reached opportunity and one of those touched
                 opportunities is won

  Each stage requires the previous one, so counts are monotonically
  non-increasing by construction (also asserted by a singular test) and
  the conversion rates are always between 0 and 1.
#}

with members as (
    select
        campaign_id,
        lead_id,
        min(touch_date) as first_touch_date
    from {{ ref('int_campaign_touches') }}
    group by campaign_id, lead_id
),

leads as (
    select
        lead_id,
        is_mql,
        mql_date
    from {{ ref('stg_leads') }}
),

lead_opportunities as (
    select
        c.lead_id,
        o.opportunity_id,
        o.created_date,
        o.is_won
    from {{ ref('stg_opportunities') }} as o
    inner join {{ ref('stg_contacts') }} as c on o.contact_id = c.contact_id
),

member_stages as (
    select
        m.campaign_id,
        m.lead_id,
        coalesce(l.is_mql and m.first_touch_date <= l.mql_date, false)
            as touched_before_mql,
        coalesce(bool_or(o.created_date >= m.first_touch_date), false)
            as touched_before_opportunity,
        coalesce(bool_or(o.created_date >= m.first_touch_date and o.is_won), false)
            as touched_before_won_opportunity
    from members as m
    inner join leads as l on m.lead_id = l.lead_id
    left join lead_opportunities as o on m.lead_id = o.lead_id
    group by m.campaign_id, m.lead_id, l.is_mql, l.mql_date, m.first_touch_date
),

lead_outcomes as (
    select
        campaign_id,
        lead_id,
        touched_before_mql as reached_mql,
        touched_before_mql and touched_before_opportunity as reached_opportunity,
        touched_before_mql
        and touched_before_opportunity
        and touched_before_won_opportunity as reached_won
    from member_stages
),

funnel as (
    select
        campaign_id,
        count(*) as leads_count,
        count(*) filter (where reached_mql) as mql_count,
        count(*) filter (where reached_opportunity) as opportunity_count,
        count(*) filter (where reached_won) as won_count
    from lead_outcomes
    group by campaign_id
)

select
    c.campaign_id,
    c.campaign_name,
    c.channel,
    c.campaign_type,
    coalesce(f.leads_count, 0) as leads_count,
    coalesce(f.mql_count, 0) as mql_count,
    coalesce(f.opportunity_count, 0) as opportunity_count,
    coalesce(f.won_count, 0) as won_count,
    round(f.mql_count / nullif(f.leads_count, 0), 4) as lead_to_mql_rate,
    round(f.opportunity_count / nullif(f.mql_count, 0), 4) as mql_to_opp_rate,
    round(f.won_count / nullif(f.opportunity_count, 0), 4) as opp_to_won_rate,
    round(f.won_count / nullif(f.leads_count, 0), 4) as lead_to_won_rate
from {{ ref('stg_campaigns') }} as c
left join funnel as f on c.campaign_id = f.campaign_id
