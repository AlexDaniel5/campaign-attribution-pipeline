"""Tests for the Markov-chain removal-effect attribution algorithm."""

from __future__ import annotations

import pytest

from campaign_attribution.markov import removal_effects


def test_hand_calculated_example():
    """Journeys: A->conv, B->null, A->B->conv.

    Transitions: START->A 2/3, START->B 1/3; A->conv 1/2, A->B 1/2;
    B->conv 1/2, B->null 1/2.
      P(conv)          = 2/3 * (1/2 + 1/2 * 1/2) + 1/3 * 1/2 = 2/3
      P(conv | no A)   = 1/3 * 1/2 = 1/6   -> RE_A = 1 - (1/6)/(2/3) = 0.75
      P(conv | no B)   = 2/3 * 1/2 = 1/3   -> RE_B = 1 - (1/3)/(2/3) = 0.5
      weights          = 0.75 / 1.25 = 0.6 and 0.5 / 1.25 = 0.4
    """
    result = removal_effects([([1], True), ([2], False), ([1, 2], True)])
    assert result.conversion_probability == pytest.approx(2 / 3)
    assert result.removal_effects == pytest.approx({1: 0.75, 2: 0.5})
    assert result.weights == pytest.approx({1: 0.6, 2: 0.4})
    assert (result.journeys, result.conversions) == (3, 2)


def test_single_campaign_gets_all_weight():
    result = removal_effects([([7], True), ([7], False)])
    assert result.removal_effects == pytest.approx({7: 1.0})
    assert result.weights == pytest.approx({7: 1.0})


def test_campaign_only_on_failed_journeys_gets_no_weight():
    """The key difference from rule-based attribution: a campaign that only
    appears on journeys that never convert earns nothing."""
    result = removal_effects([([1], True), ([1], False), ([2], False), ([2], False)])
    assert result.removal_effects[2] == 0.0
    assert result.weights == pytest.approx({1: 1.0, 2: 0.0})


def test_no_conversions_gives_zero_weights():
    result = removal_effects([([1, 2], False), ([2], False)])
    assert result.conversion_probability == 0.0
    assert result.weights == {1: 0.0, 2: 0.0}


def test_scaling_journey_counts_does_not_change_result():
    base = [([1, 2], True), ([2], False), ([1, 3], False), ([3, 2], True)]
    once = removal_effects(base)
    thrice = removal_effects(base * 3)
    assert thrice.weights == pytest.approx(once.weights)


def test_cycles_between_campaigns_are_solved_exactly():
    """1 -> 2 and 2 -> 1 transitions create a cycle; absorption must still
    be computed exactly (a naive path walk would loop)."""
    result = removal_effects([([1, 2], True), ([2, 1], False), ([1], False), ([2], True)])
    assert 0 < result.conversion_probability < 1
    assert sum(result.weights.values()) == pytest.approx(1.0)
    assert all(0 <= e <= 1 for e in result.removal_effects.values())


def test_empty_paths_are_ignored():
    result = removal_effects([([], True), ([1], True)])
    assert result.journeys == 1
    assert result.weights == pytest.approx({1: 1.0})


def test_result_is_independent_of_journey_order():
    """Bit-for-bit identical output whatever order journeys arrive in, so
    rebuilding the warehouse reproduces the same Markov weights exactly."""
    import random

    rng = random.Random(0)
    journeys = [
        ([rng.randint(1, 8) for _ in range(rng.randint(1, 4))], rng.random() < 0.3)
        for _ in range(400)
    ]
    expected = removal_effects(journeys)
    for seed in range(5):
        shuffled = journeys[:]
        random.Random(seed).shuffle(shuffled)
        assert removal_effects(shuffled) == expected
