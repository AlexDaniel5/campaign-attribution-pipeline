-- last_touch attribution credit, one row per opportunity touch: a view over the
-- stacked fct_attribution_credits table (logic: int_attribution__last_touch).
select {{ attribution_output_columns() | join(', ') }}
from {{ ref('fct_attribution_credits') }}
where attribution_model = 'last_touch'
