-- Within each dimension, a model's credited shares and the true shares
-- each sum to 1 (every campaign belongs to exactly one group).
select
    dimension,
    attribution_model,
    sum(credited_share) as credited_total,
    sum(true_share) as true_total
from {{ ref('fct_attribution_bias') }}
group by dimension, attribution_model
having
    abs(sum(credited_share) - 1) > 1e-6
    or abs(sum(true_share) - 1) > 1e-6
