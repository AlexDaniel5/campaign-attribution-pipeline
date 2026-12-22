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
    _extract_date,
    -- when the warehouse observed this state: the snapshot's updated_at
    cast(_extract_date as timestamp) as observed_at
from source
