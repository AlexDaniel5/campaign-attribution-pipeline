{#
  Ordered campaign touches per opportunity: the shared input of every
  attribution model. Materialized as a table because seven attribution
  models, the Markov journeys and several marts read it.

  A touch belongs to the lead that converted into the opportunity's
  contact and must be dated on or before the opportunity's attribution
  date, set by var('attribution_cutoff'):

    opportunity_created (default)
        the opportunity's created date. Pipeline is created when the
        opportunity is, so only touches before that moment can have
        influenced it. This is also the definition the Markov journeys
        (cut at conversion) and the simulated ground truth use, so every
        model is scored on the same footing.

    close  ("influence through close")
        closed opportunities: the actual close date
        open opportunities:   the snapshot date (var as_of_date); their
        close_date is only a forecast, so it must not decide which
        touches count. Useful for reporting late-stage influence, but it
        credits touches that happened after the pipeline already existed.

  var('excluded_channels') drops every touch from the listed channels;
  it exists for counterfactual "what if this channel had not run"
  scenarios (see campaign_attribution.analysis.robustness) and is empty
  by default.

  Opportunities with no eligible touch (e.g. sales-sourced deals) do not
  appear here; fct_attribution_coverage reports them as unattributed.
#}

{%- set cutoff = var('attribution_cutoff') -%}
{%- if cutoff not in ['opportunity_created', 'close'] -%}
    {{ exceptions.raise_compiler_error(
        "var('attribution_cutoff') must be 'opportunity_created' or 'close', got '"
        ~ cutoff ~ "'"
    ) }}
{%- endif %}

with opportunities as (
    select
        opportunity_id,
        contact_id,
        amount_usd,
        stage,
        is_closed,
        is_won,
        {% if cutoff == 'opportunity_created' -%}
            created_date as attribution_date
        {%- else -%}
            case
                when is_closed then close_date
                else cast('{{ var("as_of_date") }}' as date)
            end as attribution_date
        {%- endif %}
    from {{ ref('stg_opportunities') }}
),

touches as (
    select
        o.opportunity_id,
        o.amount_usd,
        o.stage,
        o.is_closed,
        o.is_won,
        o.attribution_date,
        t.campaign_id,
        c.channel,
        t.campaign_member_id,
        t.touch_date
    from opportunities as o
    inner join {{ ref('stg_contacts') }} as ct on o.contact_id = ct.contact_id
    inner join {{ ref('int_campaign_touches') }} as t on ct.lead_id = t.lead_id
    inner join {{ ref('stg_campaigns') }} as c on t.campaign_id = c.campaign_id
    where
        t.touch_date <= o.attribution_date
        and {{ excluded_channels_filter('c.channel') }}
)

select
    opportunity_id,
    campaign_id,
    channel,
    campaign_member_id,
    touch_date,
    attribution_date,
    stage,
    is_closed,
    is_won,
    amount_usd,
    row_number() over (
        partition by opportunity_id
        order by touch_date asc, campaign_member_id asc
    ) as touch_rank,
    count(*) over (partition by opportunity_id) as total_touches,
    date_diff('day', touch_date, attribution_date) as days_to_attribution_date
from touches
