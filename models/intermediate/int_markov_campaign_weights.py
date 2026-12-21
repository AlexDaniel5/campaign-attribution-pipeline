"""Markov-chain removal effects per campaign (dbt Python model).

Fits a first-order Markov chain over int_lead_journeys (converting and
non-converting paths) and returns each campaign's removal effect and its
normalised weight. The algorithm lives in campaign_attribution.markov so
it is unit-tested with pytest and reused by the bootstrap analysis; this
model only moves data in and out of the warehouse.
"""

from campaign_attribution.markov import removal_effects


def model(dbt, session):
    dbt.config(materialized="table")

    relation = dbt.ref("int_lead_journeys")
    path_idx = relation.columns.index("campaign_path")
    conv_idx = relation.columns.index("is_converted")
    journeys = [(row[path_idx], row[conv_idx]) for row in relation.fetchall()]
    result = removal_effects(journeys)

    rows = [
        (
            int(campaign_id),
            float(result.removal_effects[campaign_id]),
            float(result.weights[campaign_id]),
            float(result.conversion_probability),
            int(result.journeys),
            int(result.conversions),
        )
        for campaign_id in sorted(result.weights)
    ]
    columns = (
        "campaign_id integer, removal_effect double, markov_weight double, "
        "baseline_conversion_probability double, training_journeys integer, "
        "training_conversions integer"
    )
    session.execute(f"create or replace temp table markov_weights ({columns})")
    if rows:
        session.executemany("insert into markov_weights values (?, ?, ?, ?, ?, ?)", rows)
    return session.table("markov_weights")
