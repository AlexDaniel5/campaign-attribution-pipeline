{#
  Data-driven (Markov chain) attribution. Each touch is weighted by its
  campaign's Markov removal effect (int_markov_campaign_weights), learned
  from converting AND non-converting journeys, then normalized per
  opportunity. A campaign that touches many leads who never convert gets
  a low weight here even if it often appears on won deals.

  Campaigns absent from the Markov training data (e.g. only touched
  leads too young to train on) have weight 0. If every touch on an
  opportunity has weight 0, the opportunity falls back to an equal
  (linear) split so its pipeline is still fully credited.
#}

with touches as (
    select
        t.*,
        coalesce(w.markov_weight, 0.0) as markov_weight
    from {{ ref('int_opportunity_touches') }} as t
    left join {{ ref('int_markov_campaign_weights') }} as w
        on t.campaign_id = w.campaign_id
),

weighted as (
    select
        *,
        case
            when max(markov_weight) over (partition by opportunity_id) > 0
                then markov_weight
            else 1.0
        end as raw_weight
    from touches
)

{{ attribution_credits('weighted', 'markov') }}
