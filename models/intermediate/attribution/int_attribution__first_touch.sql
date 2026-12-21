{#
  First-touch attribution: 100% of the credit goes to the earliest
  touch on each opportunity. Answers "what created the demand?".
#}

with weighted as (
    select
        *,
        case when touch_rank = 1 then 1.0 else 0.0 end as raw_weight
    from {{ ref('int_opportunity_touches') }}
)

{{ attribution_credits('weighted', 'first_touch') }}
