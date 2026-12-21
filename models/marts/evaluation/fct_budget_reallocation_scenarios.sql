{#
  What-if: move budget from the worst to the best campaigns, as ranked by
  one attribution model (decision_model), and estimate the pipeline
  impact as measured by every model and, in the simulation, by the true
  incremental pipeline (evaluation_basis).

  Scenario, per decision model, over campaigns with a budget:
    - campaigns in the bottom quartile of expected_revenue_roi give up
      var('reallocation_share') of their budget;
    - the freed budget goes to the top quartile, in proportion to their
      current budget.

  Response assumption (explicit and adjustable): a campaign's pipeline
  scales with budget with diminishing returns,
      new_pipeline = pipeline * (new_budget / budget) ^ var('budget_response_elasticity').

  Reading it: if a reallocation chosen by model A looks good when
  measured by A but much worse under ground_truth, then acting on A's
  ranking would move money into campaigns that are credited, not
  incremental. Absolute numbers depend on the elasticity assumption;
  the comparison across rows is the point.
#}

{% set share = var('reallocation_share') %}
{% set elasticity = var('budget_response_elasticity') %}

with roi as (
    select
        campaign_id,
        attribution_model,
        budget_usd,
        credited_pipeline_usd,
        ntile(4) over (
            partition by attribution_model order by expected_revenue_roi asc, campaign_id asc
        ) as roi_quartile
    from {{ ref('fct_campaign_attribution_roi') }}
    where budget_usd > 0
),

pools as (
    select
        attribution_model,
        {{ share }} * sum(budget_usd) filter (where roi_quartile = 1) as budget_moved_usd,
        sum(budget_usd) filter (where roi_quartile = 4) as recipient_budget_usd,
        count(*) filter (where roi_quartile = 1) as campaigns_cut,
        count(*) filter (where roi_quartile = 4) as campaigns_boosted
    from roi
    group by attribution_model
),

new_budgets as (
    select
        r.attribution_model as decision_model,
        r.campaign_id,
        r.budget_usd,
        r.budget_usd
        + case
            when r.roi_quartile = 1 then -{{ share }} * r.budget_usd
            when r.roi_quartile = 4
                then p.budget_moved_usd * r.budget_usd / p.recipient_budget_usd
            else 0
        end as new_budget_usd
    from roi as r
    inner join pools as p on r.attribution_model = p.attribution_model
),

evaluation_values as (
    select
        attribution_model as evaluation_basis,
        campaign_id,
        credited_pipeline_usd as pipeline_usd
    from {{ ref('fct_campaign_attribution_roi') }}
    union all
    select
        'ground_truth' as evaluation_basis,
        campaign_id,
        true_incremental_pipeline_usd as pipeline_usd
    from {{ source('simulation', 'sim_campaign_ground_truth') }}
),

projected as (
    select
        b.decision_model,
        v.evaluation_basis,
        sum(v.pipeline_usd) as baseline_pipeline_usd,
        sum(
            v.pipeline_usd
            * (power(b.new_budget_usd / b.budget_usd, {{ elasticity }}) - 1)
        ) as projected_pipeline_change_usd
    from new_budgets as b
    inner join evaluation_values as v on b.campaign_id = v.campaign_id
    group by b.decision_model, v.evaluation_basis
)

select
    pr.decision_model,
    pr.evaluation_basis,
    p.budget_moved_usd,
    p.campaigns_cut,
    p.campaigns_boosted,
    pr.baseline_pipeline_usd,
    pr.projected_pipeline_change_usd,
    pr.projected_pipeline_change_usd / nullif(pr.baseline_pipeline_usd, 0)
        as projected_pipeline_change_pct
from projected as pr
inner join pools as p on pr.decision_model = p.attribution_model
