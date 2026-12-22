{#
  One row per campaign touch: the latest version of every
  campaign_member_id from the append-only raw feed.

  Incremental (delete+insert on campaign_member_id). The watermark is the
  LOAD time (_loaded_at), not the business date of the extract: each run
  reads the feed rows loaded within var('touch_lookback_days') of the
  newest load already processed, picks the latest version of every member
  seen there, and replaces those members. Because the filter is on load
  time, a row is picked up whenever it is loaded, which covers:

    - late-arriving touches (touch_date weeks before the extract);
    - backfilled files whose _extract_date is days or weeks old (a missed
      delivery re-sent later): their rows have a fresh _loaded_at, so they
      are processed although their business date is outside the lookback;
    - updates and corrections (Registered -> Attended, a fixed touch_date):
      the version with the latest last_modified_date wins; versions
      changed on the same day (last_modified_date is a date) are ordered
      by load, then by their position in the delivered file (_load_row),
      so the change listed last wins, deterministically;
    - stale re-deliveries of an older version: the row already stored is
      ranked together with the new rows, so it cannot be overwritten by an
      older version;
    - duplicate re-deliveries: identical versions collapse to one row;
    - re-runs: idempotent (the lookback re-reads the same rows).

  The lookback only matters for loads processed out of order by dbt (two
  loads followed by one build, or a load whose dbt run failed and was
  rolled back); the pipeline builds after every load.

  `dbt build --full-refresh` rebuilds from the whole feed and yields the
  same result (asserted by python_tests/test_incremental_pipeline.py and
  python_tests/test_production_scenarios.py).
#}

{{ config(
    materialized='incremental',
    unique_key='campaign_member_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail',
) }}

with new_versions as (
    select
        campaign_member_id,
        campaign_id,
        lead_id,
        member_status,
        touch_date,
        created_date,
        last_modified_date,
        _extract_date,
        _loaded_at,
        _load_id,
        _load_row
    from {{ ref('stg_campaign_members') }}
    {% if is_incremental() %}
        where _loaded_at >= (
            select max(_loaded_at) - interval ({{ var('touch_lookback_days') }}) day  -- noqa: RF02
            from {{ this }}
        )
    {% endif %}
),

{% if is_incremental() %}
    -- The stored row competes with the new versions of the same member, so
    -- a stale re-delivery (older last_modified_date) cannot overwrite it.
    versions as (
        select * from new_versions
        union all
        select
            t.campaign_member_id,
            t.campaign_id,
            t.lead_id,
            t.member_status,
            t.touch_date,
            t.created_date,
            t.last_modified_date,
            t._extract_date,
            t._loaded_at,
            t._load_id,
            -- Not stored: the stored row only ties with a re-read of its own
            -- load, which carries the same values and the real position.
            null::bigint as _load_row
        from {{ this }} as t
        where t.campaign_member_id in (select n.campaign_member_id from new_versions as n)
    ),
{% else %}
    versions as (
        select * from new_versions
    ),
{% endif %}

latest as (
    select *
    from versions
    qualify row_number() over (
        partition by campaign_member_id
        order by last_modified_date desc, _loaded_at desc, _load_row desc nulls last
    ) = 1
)

select
    campaign_member_id,
    campaign_id,
    lead_id,
    member_status,
    touch_date,
    created_date,
    last_modified_date,
    date_diff('day', touch_date, created_date) as sync_lag_days,
    _extract_date,
    _loaded_at,
    _load_id
from latest
