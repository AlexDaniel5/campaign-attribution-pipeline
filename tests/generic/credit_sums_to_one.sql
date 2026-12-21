{#
  Credit must sum to exactly 1.0 (within floating-point tolerance) across
  the touches of every opportunity, per attribution model, and no touch
  may have NULL credit (a NULL sum would otherwise slip past the
  comparison). Returns the failing opportunities.
#}
{% test credit_sums_to_one(model, tolerance=1e-9) %}

select
    attribution_model,
    opportunity_id,
    sum(credit) as total_credit
from {{ model }}
group by attribution_model, opportunity_id
having
    sum(credit) is null
    or count(credit) < count(*)
    or abs(sum(credit) - 1.0) > {{ tolerance }}

{% endtest %}
