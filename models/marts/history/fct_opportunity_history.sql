{#
  Opportunity change history from the snp_opportunities snapshot (SCD
  type 2): one row per version, with what changed versus the previous
  version. History accrues across pipeline runs (one version per change
  seen in an extract); after a single load every opportunity has one
  version.

  close_date_pushed flags forecast slippage on open deals: the expected
  close date moved later.
#}

with versions as (
    select
        opportunity_id,
        stage,
        amount_usd,
        close_date,
        is_closed,
        is_won,
        cast(dbt_valid_from as date) as valid_from,
        cast(dbt_valid_to as date) as valid_to,
        dbt_valid_to is null as is_current
    from {{ ref('snp_opportunities') }}
),

sequenced as (
    select
        *,
        row_number() over (partition by opportunity_id order by valid_from) as version_number,
        lag(stage) over (partition by opportunity_id order by valid_from) as previous_stage,
        lag(amount_usd) over (partition by opportunity_id order by valid_from)
            as previous_amount_usd,
        lag(close_date) over (partition by opportunity_id order by valid_from)
            as previous_close_date
    from versions
)

select
    opportunity_id,
    version_number,
    valid_from,
    valid_to,
    is_current,
    stage,
    previous_stage,
    amount_usd,
    previous_amount_usd,
    close_date,
    previous_close_date,
    is_closed,
    is_won,
    coalesce(stage != previous_stage, false) as stage_changed,
    coalesce(amount_usd != previous_amount_usd, false) as amount_changed,
    coalesce(not is_closed and close_date > previous_close_date, false) as close_date_pushed
from sequenced
