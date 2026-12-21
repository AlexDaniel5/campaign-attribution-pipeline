{#
  Time-decay attribution: a touch's weight halves for every
  var('time_decay_half_life_days') days between it and the opportunity's
  attribution date (see the time_decay_weight macro). Rewards late,
  deal-advancing touches; with short half-lives it converges on
  last-touch (fct_time_decay_sensitivity shows by how much).
#}

{% set half_life_days = var('time_decay_half_life_days') %}
{% if not half_life_days > 0 %}
    {{ exceptions.raise_compiler_error(
        "time_decay_half_life_days must be > 0; got " ~ half_life_days
    ) }}
{% endif %}

with touches as (
    select
        *,
        days_to_attribution_date
        - min(days_to_attribution_date) over (partition by opportunity_id)
            as days_before_latest_touch
    from {{ ref('int_opportunity_touches') }}
),

weighted as (
    select
        *,
        {{ time_decay_weight(half_life_days) }} as raw_weight
    from touches
)

{{ attribution_credits('weighted', 'time_decay') }}
