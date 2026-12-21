with source as (
    select * from {{ source('raw', 'raw_opportunities') }}
)

select
    opportunity_id,
    contact_id,
    opportunity_name,
    stage,
    amount_usd,
    cast(created_date as date) as created_date,
    cast(close_date as date) as close_date,
    is_closed,
    is_won,
    cast(last_modified_date as date) as last_modified_date,
    -- timestamp twin for the timestamp-strategy snapshot (snp_opportunities)
    cast(last_modified_date as timestamp) as last_modified_at
from source
