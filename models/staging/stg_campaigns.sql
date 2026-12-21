{#
  Campaign dimension. The CRM channel picklist is inconsistent ("PAID
  SEARCH", " paid search ", "Paid  Search"), so the label is normalized
  (trimmed, lower-cased, whitespace collapsed) and mapped to a canonical
  channel through the channel_mapping seed. Unmapped labels surface as
  NULL channel and fail the not_null test with the raw label visible.
#}

with source as (
    select * from {{ source('raw', 'raw_campaigns') }}
),

normalized as (
    select
        *,
        lower(regexp_replace(trim(channel), '\s+', ' ', 'g')) as channel_key
    from source
)

select
    n.campaign_id,
    n.campaign_name,
    m.channel,
    m.channel_group,
    m.is_paid,
    n.channel as channel_label,
    n.campaign_type,
    cast(n.start_date as date) as start_date,
    cast(n.end_date as date) as end_date,
    n.budget_usd,
    n.is_active,
    cast(n.last_modified_date as date) as last_modified_date,
    -- timestamp twin for the timestamp-strategy snapshot (snp_campaigns)
    cast(n.last_modified_date as timestamp) as last_modified_at,
    n._extract_date
from normalized as n
left join {{ ref('channel_mapping') }} as m on n.channel_key = m.channel_key
