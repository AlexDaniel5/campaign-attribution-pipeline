{#
  One row per campaign touch: the latest delivered version of every
  campaign_member_id from the append-only raw feed.

  Incremental (delete+insert on campaign_member_id). Each run reprocesses
  the extracts delivered within var('touch_lookback_days') of the newest
  extract already in this table, picks the latest version of every member
  seen in that window, and replaces those members. This handles:

    - late-arriving touches: they arrive in a newer extract regardless of
      their touch_date, so filtering on _extract_date (not touch_date)
      picks them up;
    - updates (e.g. Registered -> Attended): the newer version wins, and
      the row already stored competes too, so a stale re-delivery of an
      older version cannot overwrite a newer stored one;
    - duplicate re-deliveries: identical versions collapse to one row;
    - re-runs and out-of-order backfills inside the lookback: idempotent.

  `dbt build --full-refresh` rebuilds from every extract and yields the
  same result (asserted by python_tests/test_incremental_pipeline.py).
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
        _loaded_at
    from {{ ref('stg_campaign_members') }}
    {% if is_incremental() %}
        where _extract_date >= (
            select max(_extract_date) - {{ var('touch_lookback_days') }}  -- noqa: RF02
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
            cast(null as timestamp) as _loaded_at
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
        order by last_modified_date desc, _extract_date desc, _loaded_at desc nulls last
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
    _extract_date
from latest
