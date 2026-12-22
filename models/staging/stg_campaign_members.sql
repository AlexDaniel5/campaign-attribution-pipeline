{#
  Every delivered version of every campaign member row (the raw feed is
  append-only), lightly typed. NOT unique on campaign_member_id: use
  int_campaign_touches for one row per touch.
#}

with source as (
    select * from {{ source('raw', 'raw_campaign_members') }}
)

select
    campaign_member_id,
    campaign_id,
    lead_id,
    member_status,
    cast(touch_date as date) as touch_date,
    cast(created_date as date) as created_date,
    cast(last_modified_date as date) as last_modified_date,
    _extract_date,
    _loaded_at,
    _load_id,
    _load_row
from source
