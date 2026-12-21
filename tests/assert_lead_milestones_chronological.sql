-- Lead funnel flags and dates must agree and be in order:
--   * is_mql <=> mql_date is set, and the MQL date is not before creation
--   * is_converted <=> converted_date is set, conversion requires MQL,
--     and a lead converts on or after becoming an MQL
-- The funnel mart compares touch dates to mql_date, so a missing or
-- out-of-order date would silently change funnel counts.
select
    lead_id,
    created_date,
    is_mql,
    mql_date,
    is_converted,
    converted_date
from {{ ref('stg_leads') }}
where
    is_mql != (mql_date is not null)
    or mql_date < created_date
    or is_converted != (converted_date is not null)
    or (is_converted and not is_mql)
    or converted_date < mql_date
