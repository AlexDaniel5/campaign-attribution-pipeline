{#
  SIMULATION ONLY. Which attribution model looks most accurate depends on
  what "the truth" is taken to be. One row per (truth basis, model): the
  model's share error (total variation distance between credited and true
  pipeline shares, as in fct_attribution_model_evaluation) and Spearman
  rank correlation, against three definitions of a campaign's true
  contribution, all computed by the generator from the same replays:

    leave_one_out              pipeline lost if the campaign alone had not
                               run (the primary truth used elsewhere). Does
                               not add up: complementary touches are each
                               credited in full, substitutes get nothing.
    shapley                    exact Shapley split of each lead's
                               incremental pipeline: adds up to the
                               pipeline marketing created.
    shapley_acquisition_gated  the same, assuming a lead whose acquisition
                               campaign had not run would never have
                               entered the CRM (so later touches and sales
                               follow-up would not have happened either).

  The first two assume later touches would have happened anyway; the
  third assumes they depend on the first. Which is closer to reality is
  not knowable from CRM data, so a model is only "most accurate" relative
  to one of them.

  Reference row 'baseline_budget_share' credits pipeline in proportion to
  campaign budgets, ignoring every touch: a model that does not beat it
  adds no information about which campaigns drove pipeline.
#}

with credited as (
    select
        attribution_model,
        campaign_id,
        coalesce(pipeline_share_of_model, 0) as credited_share
    from {{ ref('fct_campaign_attribution_roi') }}
    union all
    select
        'baseline_budget_share' as attribution_model,
        campaign_id,
        coalesce(budget_usd, 0) / nullif(sum(budget_usd) over (), 0) as credited_share
    from {{ ref('stg_campaigns') }}
),

truth_long as (
    select
        'leave_one_out' as truth_basis,
        campaign_id,
        true_incremental_pipeline_usd as true_value
    from {{ source('simulation', 'sim_campaign_ground_truth') }}
    union all
    select
        'shapley' as truth_basis,
        campaign_id,
        shapley_pipeline_usd as true_value
    from {{ source('simulation', 'sim_campaign_ground_truth') }}
    union all
    select
        'shapley_acquisition_gated' as truth_basis,
        campaign_id,
        shapley_pipeline_acquisition_gated_usd as true_value
    from {{ source('simulation', 'sim_campaign_ground_truth') }}
),

truth as (
    select
        truth_basis,
        campaign_id,
        true_value / nullif(sum(true_value) over (partition by truth_basis), 0) as true_share
    from truth_long
),

paired as (
    select
        t.truth_basis,
        c.attribution_model,
        c.campaign_id,
        c.credited_share,
        t.true_share
    from credited as c
    inner join truth as t on c.campaign_id = t.campaign_id
),

ranked as (
    -- Average ranks for ties (Spearman's definition), as in
    -- fct_attribution_model_evaluation.
    select
        *,
        rank() over w_credit
        + (count(*) over (partition by truth_basis, attribution_model, credited_share) - 1)
        / 2.0 as credited_rank,
        rank() over w_truth
        + (count(*) over (partition by truth_basis, attribution_model, true_share) - 1)
        / 2.0 as true_rank
    from paired
    window
        w_credit as (partition by truth_basis, attribution_model order by credited_share desc),
        w_truth as (partition by truth_basis, attribution_model order by true_share desc)
),

by_model as (
    select
        truth_basis,
        attribution_model,
        0.5 * sum(abs(credited_share - true_share)) as share_error_tvd,
        corr(credited_rank, true_rank) as rank_correlation
    from ranked
    group by truth_basis, attribution_model
)

select
    truth_basis,
    attribution_model,
    share_error_tvd,
    rank_correlation,
    rank() over (partition by truth_basis order by share_error_tvd asc) as accuracy_rank
from by_model
