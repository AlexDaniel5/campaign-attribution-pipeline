{#
  U-shaped attribution: the first touch (demand creation) and the last
  touch (deal conversion) each receive var('u_shaped_anchor_share')
  (default 0.4); the remaining 1 - 2 * share (20%) is split across the
  middle touches. Unlike W-shaped it has no positional "middle" anchor,
  which in a CRM is an arbitrary touch rather than a funnel milestone,
  so it isolates the two touches that bracket the journey.
  Worked examples: 3 touches -> 40/20/40; 4 -> 40/10/10/40.
#}

{% set share = var('u_shaped_anchor_share') %}
{% if not (share > 0 and share <= 1 / 2) %}
    {{ exceptions.raise_compiler_error(
        "u_shaped_anchor_share must be in (0, 1/2]; got " ~ share
    ) }}
{% endif %}

with weighted as (
    {{ position_based_weights(ref('int_opportunity_touches'), share, 0, share) }}
)

{{ attribution_credits('weighted', 'u_shaped') }}
