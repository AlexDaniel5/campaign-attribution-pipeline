-- Opportunity stage, flags, and dates must agree:
--   * is_won implies is_closed; stage 'Closed Won'/'Closed Lost' match the flags
--   * the close date is not before the created date
--   * a closed opportunity cannot close after the snapshot date (as_of_date)
-- Closed opportunities are attributed up to their close date, so a
-- future-dated close would pull in touches that had not happened yet.
select
    opportunity_id,
    stage,
    is_closed,
    is_won,
    created_date,
    close_date
from {{ ref('stg_opportunities') }}
where
    (is_won and not is_closed)
    or (stage = 'Closed Won') != is_won
    or (stage in ('Closed Won', 'Closed Lost')) != is_closed
    or close_date < created_date
    or (is_closed and close_date > cast('{{ var("as_of_date") }}' as date))
