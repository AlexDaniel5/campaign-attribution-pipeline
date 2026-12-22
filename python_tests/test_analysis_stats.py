"""Statistics helpers of the stability study (campaign_attribution.analysis)."""

from __future__ import annotations

import math

import pytest

from campaign_attribution.analysis import sign_test_p, summarise_stability


def test_sign_test_matches_the_binomial_tails():
    assert sign_test_p(10, 10) == pytest.approx(2 / 2**10)
    assert sign_test_p(0, 10) == sign_test_p(10, 10)
    assert sign_test_p(5, 10) == 1.0
    # P(X <= 2) for Binomial(10, 1/2) = 56/1024, two-sided -> 112/1024
    assert sign_test_p(8, 10) == pytest.approx(112 / 1024)
    assert math.isnan(sign_test_p(0, 0))


def _world(evaluation, bias):
    return {"evaluation": evaluation, "bias": bias}


def test_summarise_stability_counts_winners_and_bias_direction():
    results = [
        _world(
            [("linear", 0.20, 0.8, 2), ("last_touch", 0.10, 0.9, 1)],
            [("channel", "Events", "linear", 1.5), ("channel", "Events", "last_touch", 0.5)],
        ),
        _world(
            [("linear", 0.30, 0.6, 1), ("last_touch", 0.40, 0.5, 2)],
            [("channel", "Events", "linear", 1.2), ("channel", "Events", "last_touch", None)],
        ),
    ]
    models, bias = summarise_stability(results)
    by_model = {r[0]: r for r in models}
    assert by_model["linear"][1] == 2
    assert by_model["linear"][2] == pytest.approx(0.25)  # mean share error
    assert by_model["linear"][4:6] == (0.20, 0.30)  # min, max
    assert by_model["linear"][8] == 1 and by_model["last_touch"][8] == 1  # times best
    rows = {(r[1], r[2]): r for r in bias}
    linear = rows[("Events", "linear")]
    assert linear[3] == 2 and linear[7] == 1.0  # both worlds over-credit
    assert linear[8] == pytest.approx(sign_test_p(2, 2))
    # A world without a ratio (no true effect) is left out, not counted as 0.
    assert rows[("Events", "last_touch")][3] == 1


def test_exact_ties_are_left_out_of_the_sign_test():
    results = [
        _world([("linear", 0.2, 0.8, 1)], [("channel", "Email", "linear", r)])
        for r in (1.5, 1.2, 1.0)
    ]
    _, bias = summarise_stability(results)
    (row,) = bias
    assert row[3] == 3  # every world is still described
    assert row[8] == pytest.approx(sign_test_p(2, 2))  # but only signed worlds are tested


def test_sweeps_are_relative_to_the_base_world():
    from campaign_attribution.analysis import sweeps
    from campaign_attribution.profiles import GeneratorConfig

    base = GeneratorConfig(mql_multiplier=4.0, sales_cycle_multiplier=1.5)
    s = dict(sweeps(base)["conversion_strength"])
    assert s["x2"]["mql_multiplier"] == 8.0
    assert dict(sweeps(base)["sales_cycle"])["x0.5"]["sales_cycle_multiplier"] == 0.75


def test_holm_adjustment():
    from campaign_attribution.analysis import holm_adjust

    # Textbook example: sorted p 0.01, 0.02, 0.03, 0.04 with m = 4 ->
    # 0.04, 0.06, 0.06 (monotone), 0.06.
    adjusted = holm_adjust([0.03, 0.01, 0.04, 0.02])
    assert adjusted == pytest.approx([0.06, 0.04, 0.06, 0.06])
    assert holm_adjust([0.5, float("nan")])[0] == pytest.approx(0.5)
    assert all(p <= 1.0 for p in holm_adjust([0.9, 0.8, 0.7]))
