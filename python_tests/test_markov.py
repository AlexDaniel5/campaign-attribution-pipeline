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


@pytest.mark.parametrize("seed", [0, 1, 2])
def test_closed_form_matches_the_direct_method(seed):
    """removal_effects (one matrix inversion) equals re-solving the chain
    with each campaign removed, on random journeys with repeats and cycles."""
    import random

    from campaign_attribution.markov import removal_effects_reference

    rng = random.Random(seed)
    journeys = [
        ([rng.randint(1, 15) for _ in range(rng.randint(1, 6))], rng.random() < 0.25)
        for _ in range(600)
    ]
    fast, slow = removal_effects(journeys), removal_effects_reference(journeys)
    assert fast.conversion_probability == pytest.approx(slow.conversion_probability, rel=1e-12)
    assert fast.removal_effects == pytest.approx(slow.removal_effects, rel=1e-9, abs=1e-12)
    assert fast.weights == pytest.approx(slow.weights, rel=1e-9, abs=1e-12)


def test_hundreds_of_campaigns_are_fast():
    """The direct method took ~2 minutes at 200 campaigns; the closed form
    must handle a large campaign catalogue in well under a second or two."""
    import random
    import time

    rng = random.Random(0)
    journeys = [
        ([rng.randint(1, 400) for _ in range(rng.randint(1, 5))], rng.random() < 0.05)
        for _ in range(20_000)
    ]
    t0 = time.perf_counter()
    result = removal_effects(journeys)
    assert time.perf_counter() - t0 < 10
    assert sum(result.weights.values()) == pytest.approx(1.0)


def test_importing_the_package_leaves_numpy_nothing_to_delete_from_the_environment():
    """numpy's first import adds OPENBLAS_MAIN_FREE / GOTOBLAS_MAIN_FREE to
    os.environ and deletes them again; inside dbt's Markov Python model that
    races with other worker threads reading the environment (a KeyError in an
    unrelated model, about 9 imports in 10 under a busy reader). The package
    sets them first, so numpy must find nothing to add."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    env = {k: v for k, v in os.environ.items() if not k.endswith("BLAS_MAIN_FREE")}
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "import os, sys, campaign_attribution\n"
            "assert 'numpy' in sys.modules\n"
            "print(os.environ.get('OPENBLAS_MAIN_FREE'), os.environ.get('GOTOBLAS_MAIN_FREE'))",
        ],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    # Still set after numpy's import: numpy did not add (and then delete) them.
    assert out.stdout.split() == ["1", "1"]
