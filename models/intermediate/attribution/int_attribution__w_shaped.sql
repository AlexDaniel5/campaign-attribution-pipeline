{#
  W-shaped attribution: the first, middle and last touches each receive
  var('w_shaped_anchor_share') (default 0.3, the classic 30/30/30); the
  remaining 1 - 3 * share (10%) is split across the other touches. See
  the position_based_weights macro for anchor and short-journey rules.
  Worked examples: 4 touches -> 30/10/30/30; 5 -> 30/5/30/5/30.
#}

{% set share = var('w_shaped_anchor_share') %}
{% if not (share > 0 and share <= 1 / 3) %}
    {{ exceptions.raise_compiler_error(
        "w_shaped_anchor_share must be in (0, 1/3]; got " ~ share
    ) }}
{% endif %}

with weighted as (
    {{ position_based_weights(ref('int_opportunity_touches'), share, share, share) }}
)

{{ attribution_credits('weighted', 'w_shaped') }}
