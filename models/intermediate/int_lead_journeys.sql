{#
  One row per marketing lead: its ordered campaign path and whether it
  converted (produced an opportunity). Training data for the Markov
  model, which, unlike rule-based attribution, learns from journeys that
  did NOT convert as well.

  Leakage and censoring controls:
    - converting leads keep only touches on or before the opportunity's
      created date: touches after conversion cannot have caused it;
    - leads younger than var('markov_min_lead_age_days') are excluded:
      they have not had time to convert, and labelling them as failures
      would bias campaigns that ran recently.
#}

with conversions as (
    select
        ct.lead_id,
        min(o.created_date) as converted_date
    from {{ ref('stg_opportunities') }} as o
    inner join {{ ref('stg_contacts') }} as ct on o.contact_id = ct.contact_id
    group by ct.lead_id
),

eligible_leads as (
    select
        l.lead_id,
        cv.converted_date
    from {{ ref('stg_leads') }} as l
    left join conversions as cv on l.lead_id = cv.lead_id
    where
        l.created_date
        <= cast('{{ var("as_of_date") }}' as date) - {{ var('markov_min_lead_age_days') }}
),

path_touches as (
    select
        e.lead_id,
        e.converted_date,
        t.campaign_id,
        t.touch_date,
        t.campaign_member_id
    from eligible_leads as e
    inner join {{ ref('int_campaign_touches') }} as t on e.lead_id = t.lead_id
    inner join {{ ref('stg_campaigns') }} as c on t.campaign_id = c.campaign_id
    where
        (e.converted_date is null or t.touch_date <= e.converted_date)
        and {{ excluded_channels_filter('c.channel') }}
)

select
    lead_id,
    list(campaign_id order by touch_date asc, campaign_member_id asc) as campaign_path,
    count(*) as path_length,
    converted_date is not null as is_converted
from path_touches
group by lead_id, converted_date
