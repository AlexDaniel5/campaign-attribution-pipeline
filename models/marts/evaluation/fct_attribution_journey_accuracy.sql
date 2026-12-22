{#
  SIMULATION ONLY. How well each model splits credit WITHIN a journey.

  fct_attribution_model_evaluation compares campaign totals. A model can
  misallocate inside every journey and still score well there, when its
  errors cancel out across campaigns (each campaign sits early in some
  journeys and late in others). This mart scores the allocation rule
  itself: for every opportunity, the credit a model gives each campaign
  against that campaign's share of the opportunity's true incremental
  pipeline (exact Shapley split, sim_opportunity_truth), as a total
  variation distance (0 = same split, 1 = disjoint), averaged with
  pipeline weights over the opportunities that both the model credits and
  marketing truly influenced.

    journey_split_error              the pipeline-weighted mean TVD above
    opportunities_scored             opportunities in that mean
    credited_pipeline_not_incremental_share
                                     share of the pipeline a model credits
                                     that marketing did not create at all
                                     (a sales-only conversion credited to
                                     the touches before it): an error no
                                     split can fix, the same for every
                                     rule-based model.

  Basis 'shapley' assumes later touches would have happened without the
  acquisition campaign; 'shapley_acquisition_gated' that they would not.
#}

with credits as (
    select
        attribution_model,
        opportunity_id,
        campaign_id,
        sum(credit) as credit
    from {{ ref('fct_attribution_credits') }}
    group by attribution_model, opportunity_id, campaign_id
),

opportunities as (
    select distinct
        attribution_model,
        opportunity_id,
        amount_usd
    from {{ ref('fct_attribution_credits') }}
),

truth_long as (
    select
        'shapley' as truth_basis,
        opportunity_id,
        campaign_id,
        shapley_pipeline_usd as true_value
    from {{ source('simulation', 'sim_opportunity_truth') }}
    union all
    select
        'shapley_acquisition_gated' as truth_basis,
        opportunity_id,
        campaign_id,
        shapley_pipeline_acquisition_gated_usd as true_value
    from {{ source('simulation', 'sim_opportunity_truth') }}
),

truth as (
    select
        truth_basis,
        opportunity_id,
        campaign_id,
        true_value
        / nullif(sum(true_value) over (partition by truth_basis, opportunity_id), 0) as true_share,
        sum(true_value) over (partition by truth_basis, opportunity_id) as incremental_usd
    from truth_long
),

incremental as (
    select distinct
        truth_basis,
        opportunity_id
    from truth
    where incremental_usd > 0
),

bases as (
    select distinct truth_basis from truth_long
),

scored_opportunities as (
    -- Opportunities a model credits that marketing truly influenced.
    select
        b.truth_basis,
        o.attribution_model,
        o.opportunity_id,
        o.amount_usd
    from opportunities as o
    cross join bases as b
    inner join incremental as i
        on b.truth_basis = i.truth_basis and o.opportunity_id = i.opportunity_id
),

campaign_pairs as (
    -- Every campaign the model credits OR that truly contributed (including
    -- touches the CRM never recorded), so both splits sum to 1.
    select
        s.truth_basis,
        s.attribution_model,
        s.opportunity_id,
        c.campaign_id
    from scored_opportunities as s
    inner join credits as c
        on s.attribution_model = c.attribution_model and s.opportunity_id = c.opportunity_id
    union
    select
        s.truth_basis,
        s.attribution_model,
        s.opportunity_id,
        t.campaign_id
    from scored_opportunities as s
    inner join truth as t
        on s.truth_basis = t.truth_basis and s.opportunity_id = t.opportunity_id
),

per_opportunity as (
    select
        p.truth_basis,
        p.attribution_model,
        p.opportunity_id,
        0.5 * sum(abs(coalesce(c.credit, 0) - coalesce(t.true_share, 0))) as split_error
    from campaign_pairs as p
    left join credits as c
        on
            p.attribution_model = c.attribution_model
            and p.opportunity_id = c.opportunity_id
            and p.campaign_id = c.campaign_id
    left join truth as t
        on
            p.truth_basis = t.truth_basis
            and p.opportunity_id = t.opportunity_id
            and p.campaign_id = t.campaign_id
    group by p.truth_basis, p.attribution_model, p.opportunity_id
),

weighted as (
    select
        p.truth_basis,
        p.attribution_model,
        p.split_error,
        s.amount_usd
    from per_opportunity as p
    inner join scored_opportunities as s
        on
            p.truth_basis = s.truth_basis
            and p.attribution_model = s.attribution_model
            and p.opportunity_id = s.opportunity_id
),

not_incremental as (
    select
        b.truth_basis,
        o.attribution_model,
        coalesce(sum(o.amount_usd) filter (where i.opportunity_id is null), 0)
        / sum(o.amount_usd) as credited_pipeline_not_incremental_share
    from opportunities as o
    cross join bases as b
    left join incremental as i
        on b.truth_basis = i.truth_basis and o.opportunity_id = i.opportunity_id
    group by b.truth_basis, o.attribution_model
),

by_model as (
    select
        truth_basis,
        attribution_model,
        sum(split_error * amount_usd) / sum(amount_usd) as journey_split_error,
        count(*) as opportunities_scored
    from weighted
    group by truth_basis, attribution_model
)

select
    m.truth_basis,
    m.attribution_model,
    m.journey_split_error,
    m.opportunities_scored,
    n.credited_pipeline_not_incremental_share,
    rank() over (partition by m.truth_basis order by m.journey_split_error asc) as accuracy_rank
from by_model as m
inner join not_incremental as n
    on m.truth_basis = n.truth_basis and m.attribution_model = n.attribution_model
