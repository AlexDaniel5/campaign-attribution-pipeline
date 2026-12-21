{#
  All attribution methods stacked: one row per opportunity touch per
  attribution model. The single materialized attribution table; the
  per-model fct_attribution_<model> marts are views over it, and the
  campaign marts aggregate it.

  Credit sums to 1.0 per (opportunity_id, attribution_model), so filter
  to a single attribution_model before summing credited_amount; summing
  across models counts each opportunity's pipeline once per model.
#}

{% for model_name in attribution_models() %}
    select {{ attribution_output_columns() | join(', ') }}
    from {{ ref('int_attribution__' ~ model_name) }}
    {% if not loop.last %}union all{% endif %}
{% endfor %}
