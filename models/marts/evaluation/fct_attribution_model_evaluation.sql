{#
  SIMULATION ONLY. How well each attribution model recovers the true
  incremental contribution of campaigns (one row per model):

    share_error_tvd      total variation distance between credited and true
                         pipeline shares: 0.5 * sum |credited - true|.
                         The share of pipeline credit that sits on the
                         wrong campaigns (0 = perfect, 1 = disjoint).
    rank_correlation     Spearman correlation between credited and true
                         campaign ranks (1 = same ordering)
    top5_overlap         how many of the true top-5 campaigns the model
                         also ranks top-5
    max_overcredit_share largest single over-credit, and which campaign
    accuracy_rank        1 = lowest share_error_tvd

  Rule-based models are not trying to estimate incrementality, so this is
  a test of how misleading they are when read as "what drove pipeline",
  which is how they are usually read.
#}

with errors as (
    select
        *,
        -- Average ranks for ties (Spearman's definition): rank() gives tied
        -- campaigns the best rank of the group, which biases the
        -- correlation when several campaigns share a share (e.g. zero credit).
        credited_rank
        + (count(*) over (partition by attribution_model, credited_pipeline_share) - 1) / 2.0
            as credited_avg_rank,
        true_rank
        + (count(*) over (partition by attribution_model, true_pipeline_share) - 1) / 2.0
            as true_avg_rank
    from {{ ref('fct_campaign_credit_vs_truth') }}
),

by_model as (
    select
        attribution_model,
        count(*) as campaigns,
        0.5 * sum(abs(share_error)) as share_error_tvd,
        corr(credited_avg_rank, true_avg_rank) as rank_correlation,
        count(*) filter (where credited_rank <= 5 and true_rank <= 5) as top5_overlap,
        max(share_error) as max_overcredit_share,
        arg_max(campaign_name, share_error) as most_overcredited_campaign,
        min(share_error) as max_undercredit_share,
        arg_min(campaign_name, share_error) as most_undercredited_campaign
    from errors
    group by attribution_model
)

select
    *,
    rank() over (order by share_error_tvd asc) as accuracy_rank
from by_model
