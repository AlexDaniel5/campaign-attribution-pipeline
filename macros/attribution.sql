{#
  Shared building blocks for attribution.

  attribution_models() is the single list of attribution methods. Each
  method is implemented by models/intermediate/attribution/
  int_attribution__<name>.sql; the stacked mart (fct_attribution_credits),
  the per-model mart views and the campaign marts all iterate over it, so
  adding a method means adding its intermediate model plus one entry here.
#}
{% macro attribution_models() -%}
    {{ return([
        'first_touch',
        'last_touch',
        'linear',
        'time_decay',
        'u_shaped',
        'w_shaped',
        'markov',
    ]) }}
{%- endmacro %}


{#
  attribution_output_columns() is the column list (in order) of every
  attribution model, shared by attribution_credits() and the stacked mart.
#}
{% macro attribution_output_columns() -%}
    {{ return([
        'opportunity_id',
        'campaign_id',
        'channel',
        'campaign_member_id',
        'touch_date',
        'touch_rank',
        'total_touches',
        'days_to_attribution_date',
        'stage',
        'is_closed',
        'is_won',
        'amount_usd',
        'attribution_model',
        'credit',
        'credited_amount',
    ]) }}
{%- endmacro %}


{#
  attribution_credits(weighted, attribution_model)

  Takes a relation/CTE of int_opportunity_touches rows that carries a
  non-negative raw_weight per touch, normalizes the weights to credit
  (credit = raw_weight / sum(raw_weight) per opportunity, so credit sums
  to 1.0 by construction), and emits the standard attribution columns.
  Every attribution model ends with this macro, which keeps the output
  schema identical across methods.

  The denominator uses fsum (compensated/Kahan summation) rather than
  sum: a plain floating-point sum depends on the order DuckDB happens to
  add rows in, so e.g. W-shaped weights 0.3 + 0.1 + 0.3 + 0.3 could
  total 0.9999999999999999 on one run and 1.0 on the next, making credit
  non-deterministic in the last bit.
#}
{% macro attribution_credits(weighted, attribution_model) %}
    select
        {{ attribution_output_columns() | join(',\n        ') }}
    from (
        select
            *,
            cast('{{ attribution_model }}' as varchar) as attribution_model,
            credit * amount_usd as credited_amount
        from (
            select
                *,
                raw_weight
                / nullif(fsum(raw_weight) over (partition by opportunity_id), 0)
                    as credit
            from {{ weighted }}
        ) as normalized
    ) as credited
{% endmacro %}


{#
  position_based_weights(touches, first_share, middle_share, last_share)

  Position-based attribution (U-shaped, W-shaped). The first and last
  touches, and when middle_share > 0 the middle touch
  (touch_rank = round((n + 1) / 2), the upper middle for even n), are
  anchors receiving their share; the remainder
  1 - first - middle - last is split evenly across the other touches.
  When every touch is an anchor (short journeys) the anchors overlap or
  leave no remainder recipients, so credit is split evenly across the
  touches instead.

  The remainder is computed in DECIMAL before the cast to double (the
  shares render as decimal literals), so e.g. 1 - 0.3 - 0.3 - 0.3 is
  exactly 0.1 rather than 0.10000000000000009.

  Returns a SELECT over `touches` that adds raw_weight.
#}
{% macro position_based_weights(touches, first_share, middle_share, last_share) %}
    {% if not (first_share > 0 and last_share > 0 and middle_share >= 0
               and first_share + middle_share + last_share <= 1) %}
        {{ exceptions.raise_compiler_error(
            "position-based shares must be first > 0, last > 0, middle >= 0 and sum <= 1; got "
            ~ first_share ~ " / " ~ middle_share ~ " / " ~ last_share
        ) }}
    {% endif %}
    select
        *,
        case
            when non_anchor_touches = 0 then 1.0
            when touch_rank = 1 then cast({{ first_share }} as double)
            when touch_rank = total_touches then cast({{ last_share }} as double)
            when is_anchor then cast({{ middle_share }} as double)
            else
                cast(1 - {{ first_share }} - {{ middle_share }} - {{ last_share }} as double)
                / non_anchor_touches
        end as raw_weight
    from (
        select
            *,
            count(*) filter (where not is_anchor)
                over (partition by opportunity_id)
                as non_anchor_touches
        from (
            select
                *,
                touch_rank in (
                    1,
                    total_touches
                    {%- if middle_share > 0 %},
                    cast(round((total_touches + 1) / 2.0) as integer)
                    {%- endif %}
                ) as is_anchor
            from {{ touches }}
        ) as anchored
    ) as counted
{% endmacro %}


{#
  time_decay_weight(half_life_days)

  Raw time-decay weight 2 ^ (-days / half_life), measured from the
  opportunity's most recent touch. Expects a column
  days_before_latest_touch = days_to_attribution_date - min(days) per
  opportunity. The shift cancels after normalization (the common factor
  2 ^ (-min_days / half_life) divides out), but keeps the largest raw
  weight at exactly 1.0, so touches years before the attribution date
  cannot underflow to 0.0 and turn the opportunity's credit into NULL.

  half_life_days may be a literal or a column (used by the half-life
  sensitivity mart).
#}
{% macro time_decay_weight(half_life_days) -%}
    power(2.0, -1.0 * days_before_latest_touch / {{ half_life_days }})
{%- endmacro %}


{% macro excluded_channels_filter(column) -%}
    {#- Boolean condition: false for touches on channels in
        var('excluded_channels'), true when nothing is excluded. -#}
    {%- set excluded = var('excluded_channels') -%}
    {%- if excluded -%}
        {{ column }} not in (
            {%- for ch in excluded %}'{{ ch | replace("'", "''") }}'{{ ", " if not loop.last }}{% endfor -%}
        )
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
