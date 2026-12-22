"""The controlled-experiment knobs of the generator and the Shapley ground
truth (campaign_attribution.experiments). Each knob must do what the
experiment that uses it claims, as seen by the ground truth: the truth,
not an attribution model, is what has to move."""

from __future__ import annotations

from collections import defaultdict

import pytest

from campaign_attribution.experiments import experiments
from campaign_attribution.extract import render_extract
from campaign_attribution.generator import simulate_world, simulation_tables
from campaign_attribution.loader import SIMULATION_DDL
from campaign_attribution.profiles import GeneratorConfig

SMALL = {"n_leads": 3000, "n_campaigns": 16}


def _world(**overrides):
    return simulate_world(GeneratorConfig(**{**SMALL, **overrides}))


def _position_shares(world) -> dict[str, float]:
    """Share of the true (Shapley) pipeline per journey position."""
    shapley = {
        k[len("shapley_") :]: v for k, v in world.diagnostics.items() if k.startswith("shapley_")
    }
    total = sum(shapley.values())
    return {k: v / total for k, v in shapley.items()}


def _experiment(name: str) -> dict:
    return next(e.overrides for e in experiments() if e.name == name)


def test_knob_validation():
    with pytest.raises(ValueError, match="lift_profile"):
        GeneratorConfig(lift_profile="flat")
    with pytest.raises(ValueError, match="position_weights"):
        GeneratorConfig(position_weights=(1.0, 1.0))
    with pytest.raises(ValueError, match="position_weights"):
        GeneratorConfig(position_weights=(1.0, -0.5, 1.0))
    with pytest.raises(ValueError, match="conversion_timing"):
        GeneratorConfig(conversion_timing="weekly")
    with pytest.raises(ValueError, match="channel_synergy"):
        GeneratorConfig(channel_synergy=-1.0)
    GeneratorConfig(touch_effect_mode="persistent")  # accepted


def test_experiment_knobs_default_to_the_unchanged_world():
    base = GeneratorConfig(n_leads=1500, n_campaigns=12)
    explicit = GeneratorConfig(
        n_leads=1500,
        n_campaigns=12,
        lead_seed=base.seed,
        lift_profile="channel",
        position_weights=(1.0, 1.0, 1.0),
        conversion_timing="touch",
        channel_synergy=0.0,
    )
    tables = [
        {**render_extract(w, cfg.as_of), **simulation_tables(w)}
        for cfg in (base, explicit)
        for w in [simulate_world(cfg)]
    ]
    assert tables[0] == tables[1]
    assert len(tables[0]["raw_leads"]) == 1500


def test_lead_seed_redraws_prospects_for_the_same_marketing_plan():
    a = _world(lead_seed=1)
    b = _world(lead_seed=2)
    assert a.campaigns == b.campaigns
    assert [lead.email for lead in a.leads] != [lead.email for lead in b.leads]


@pytest.mark.parametrize("mode", ["independent", "cumulative", "persistent"])
def test_shapley_truth_is_efficient_and_non_negative(mode):
    """Per opportunity: Shapley credits are >= 0 (outcomes are monotone in the
    touch set) and sum to at most the deal; the acquisition-gated variant
    gives the whole deal away (without its acquisition campaign the lead
    never exists, so the empty coalition is worth nothing)."""
    world = _world(touch_effect_mode=mode)
    as_of = world.config.as_of
    amount = {}  # the pipeline value the truth splits: the amount known at as_of
    for lead in world.leads:
        opp = lead.opportunity
        if opp and lead.touches:
            revised = opp.amount_revised_date is not None and opp.amount_revised_date <= as_of
            amount[opp.opportunity_id] = opp.revised_amount_usd if revised else opp.amount_usd
    shapley, gated = defaultdict(float), defaultdict(float)
    for row in world.opportunity_truth:
        assert row["shapley_pipeline_usd"] >= -1e-9
        assert row["shapley_pipeline_acquisition_gated_usd"] >= -1e-9
        shapley[row["opportunity_id"]] += row["shapley_pipeline_usd"]
        gated[row["opportunity_id"]] += row["shapley_pipeline_acquisition_gated_usd"]
    assert set(gated) == set(amount)
    for opp, value in amount.items():
        assert gated[opp] == pytest.approx(value)
        assert shapley[opp] <= value + 1e-6
    # The campaign-level truth is the sum of the per-opportunity truth.
    by_campaign = defaultdict(float)
    for row in world.opportunity_truth:
        by_campaign[row["campaign_id"]] += row["shapley_pipeline_usd"]
    for row in world.ground_truth:
        assert row["shapley_pipeline_usd"] == pytest.approx(by_campaign[row["campaign_id"]])


@pytest.mark.parametrize(
    ("experiment", "position"),
    [("early_touches", "first"), ("middle_touches", "middle"), ("late_touches", "last")],
)
def test_position_experiments_put_the_true_effect_where_they_claim(experiment, position):
    shares = _position_shares(_world(**_experiment(experiment)))
    others = [p for p in ("first", "middle", "last") if p != position]
    assert all(shares[position] > 3 * shares[p] for p in others), shares


def test_equal_positions_spread_the_true_effect():
    shares = _position_shares(_world(**_experiment("persistent_equal")))
    assert max(shares[p] for p in ("first", "middle", "last")) < 0.45, shares


def test_channel_synergy_raises_conversion():
    def opportunities(synergy):
        world = _world(**{**_experiment("persistent_equal"), "channel_synergy": synergy})
        return sum(1 for lead in world.leads if lead.opportunity)

    assert opportunities(3.0) > 1.2 * opportunities(0.0)


def test_simulation_tables_match_the_warehouse_ddl():
    world = _world()
    tables = simulation_tables(world)
    assert set(tables) == set(SIMULATION_DDL)
    for table, rows in tables.items():
        columns = [
            line.split()[0] for line in SIMULATION_DDL[table].strip().splitlines() if line.strip()
        ]
        assert rows and all(list(r) == columns for r in rows), table
