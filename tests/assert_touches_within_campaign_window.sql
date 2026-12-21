-- Campaign touches should fall inside the campaign's running window.
-- Real CRMs do allow members to be added outside it (e.g. late list
-- uploads), so this warns rather than fails; a large count means the
-- campaign ROI mart is matching budget to activity from another period.
{{ config(severity='warn') }}

select
    m.campaign_member_id,
    m.campaign_id,
    m.touch_date,
    c.start_date,
    c.end_date
from {{ ref('stg_campaign_members') }} as m
inner join {{ ref('stg_campaigns') }} as c on m.campaign_id = c.campaign_id
where m.touch_date not between c.start_date and c.end_date
