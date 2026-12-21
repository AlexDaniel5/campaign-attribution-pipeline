{#
  Linear attribution: every touch on the opportunity gets an equal share
  (1 / total_touches). A neutral baseline that treats all touches alike.
#}

with weighted as (
    select
        *,
        1.0 as raw_weight
    from {{ ref('int_opportunity_touches') }}
)

{{ attribution_credits('weighted', 'linear') }}
