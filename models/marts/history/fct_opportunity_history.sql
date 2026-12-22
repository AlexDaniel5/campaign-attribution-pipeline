{#
  Opportunity change history from the snp_opportunities snapshot (SCD
  type 2): one row per version, with what changed versus the previous
  version. History accrues across pipeline runs (one version per change
  seen in an extract); after a single load every opportunity has one
  version.

  close_date_pushed flags forecast slippage on open deals: the expected
  close date moved later.

  is_silent_correction flags a version whose values changed while the
  CRM's last_modified_date did not: a data fix or backfill that bypassed
  the normal edit path. Such changes are invisible to any process that
  trusts last_modified_date, which is why the snapshot uses the check
  strategy.

  valid_from / valid_to are the extract dates on which the warehouse first
  observed each version; last_modified_date is the CRM's own change date.
#}

with versions as (
    select
        opportunity_id,
        stage,
        amount_usd,
        close_date,
        is_closed,
        is_won,
        last_modified_date,
        cast(dbt_valid_from as date) as valid_from,
        cast(dbt_valid_to as date) as valid_to,
        dbt_valid_to is null as is_current,
        -- hard_deletes: invalidate closes the last version of a record that
        -- disappeared from the extract; no current version = deleted.
        not bool_or(dbt_valid_to is null) over (partition by opportunity_id) as is_deleted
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
            as previous_close_date,
        lag(last_modified_date) over (partition by opportunity_id order by valid_from)
            as previous_last_modified_date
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
    last_modified_date,
    is_deleted,
    coalesce(stage != previous_stage, false) as stage_changed,
    coalesce(amount_usd != previous_amount_usd, false) as amount_changed,
    coalesce(not is_closed and close_date > previous_close_date, false) as close_date_pushed,
    coalesce(
        version_number > 1 and last_modified_date = previous_last_modified_date, false
    ) as is_silent_correction
from sequenced
