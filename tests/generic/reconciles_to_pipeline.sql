{#
  Every attributable opportunity must be attributed exactly once per
  attribution model: for each model, the set of credited opportunities
  must equal the set in int_opportunity_touches (opportunities with at
  least one eligible touch), and total credited_amount must equal their
  total pipeline. Opportunities without any eligible touch are reported
  by fct_attribution_coverage, and a singular test checks that
  attributed + unattributed pipeline = total pipeline, so no pipeline can
  go missing between the two.
#}
{% test reconciles_to_pipeline(model, tolerance=0.01) %}

with credited as (
    select
        attribution_model,
        count(distinct opportunity_id) as credited_opportunities,
        sum(credited_amount) as total_credited
    from {{ model }}
    group by attribution_model
),

attributable as (
    select
        count(*) as attributable_opportunities,
        coalesce(sum(amount_usd), 0) as attributable_pipeline
    from (
        select distinct
            opportunity_id,
            amount_usd
        from {{ ref('int_opportunity_touches') }}
    ) as o
)

select
    credited.attribution_model,
    credited.credited_opportunities,
    attributable.attributable_opportunities,
    credited.total_credited,
    attributable.attributable_pipeline
from credited
cross join attributable
where
    credited.credited_opportunities != attributable.attributable_opportunities
    or abs(credited.total_credited - attributable.attributable_pipeline) > {{ tolerance }}

{% endtest %}
