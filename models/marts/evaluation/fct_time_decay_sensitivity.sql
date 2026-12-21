{#
  How much time-decay results depend on the chosen half-life: credited
  pipeline per campaign under each half-life in
  var('time_decay_sensitivity_half_lives'). Uses the same weight macro as
  int_attribution__time_decay, so the production model is exactly the
  row whose half_life_days equals var('time_decay_half_life_days').

  Short half-lives converge on last-touch; very long ones on linear.
  A campaign whose share moves a lot across reasonable half-lives has a
  conclusion that depends on an arbitrary parameter.
#}

with half_lives as (
    {% for h in var('time_decay_sensitivity_half_lives') %}
        select {{ h }} as half_life_days
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

touches as (
    select
        opportunity_id,
        campaign_id,
        amount_usd,
        is_won,
        days_to_attribution_date
        - min(days_to_attribution_date) over (partition by opportunity_id)
            as days_before_latest_touch
    from {{ ref('int_opportunity_touches') }}
),

weighted as (
    select
        t.*,
        h.half_life_days,
        {{ time_decay_weight('h.half_life_days') }} as raw_weight
    from touches as t
    cross join half_lives as h
),

credited as (
    select
        *,
        raw_weight
        / fsum(raw_weight) over (partition by half_life_days, opportunity_id) as credit
    from weighted
),

by_campaign as (
    select
        half_life_days,
        campaign_id,
        sum(credit * amount_usd) as credited_pipeline_usd,
        sum(credit * amount_usd) filter (where is_won) as credited_won_revenue_usd
    from credited
    group by half_life_days, campaign_id
)

select
    half_life_days,
    campaign_id,
    credited_pipeline_usd,
    coalesce(credited_won_revenue_usd, 0) as credited_won_revenue_usd,
    credited_pipeline_usd
    / sum(credited_pipeline_usd) over (partition by half_life_days) as pipeline_share,
    rank() over (
        partition by half_life_days order by credited_pipeline_usd desc
    ) as pipeline_rank
from by_campaign
