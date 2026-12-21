-- No campaign touch may be dated after the snapshot date (as_of_date).
-- Open opportunities are attributed with every touch up to as_of_date, so
-- a future-dated touch indicates a bad extract or a stale as_of_date var.
select
    campaign_member_id,
    touch_date
from {{ ref('stg_campaign_members') }}
where touch_date > cast('{{ var("as_of_date") }}' as date)
