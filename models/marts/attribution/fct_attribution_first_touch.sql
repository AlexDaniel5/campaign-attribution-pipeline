-- first_touch attribution credit, one row per opportunity touch: a view over the
-- stacked fct_attribution_credits table (logic: int_attribution__first_touch).
select {{ attribution_output_columns() | join(', ') }}
from {{ ref('fct_attribution_credits') }}
where attribution_model = 'first_touch'
