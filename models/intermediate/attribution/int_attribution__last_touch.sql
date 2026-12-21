{#
  Last-touch attribution: 100% of the credit goes to the final touch on
  or before the opportunity's attribution date. With the default cutoff
  (opportunity creation) it answers "what converted the lead into
  pipeline?"; with attribution_cutoff = close, "what most recently
  touched the deal?".
#}

with weighted as (
    select
        *,
        case when touch_rank = total_touches then 1.0 else 0.0 end as raw_weight
    from {{ ref('int_opportunity_touches') }}
)

{{ attribution_credits('weighted', 'last_touch') }}
