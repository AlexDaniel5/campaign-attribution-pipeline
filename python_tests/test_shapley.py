"""The ground-truth splitter must satisfy the Shapley axioms on games whose
answer is known, independently of anything in the attribution models."""

from __future__ import annotations

import itertools
import math
import random

import pytest

from campaign_attribution.shapley import shapley_values


def test_additive_game_gives_each_player_its_own_worth():
    own = {"a": 3.0, "b": 5.0, "c": 0.5}
    phi = shapley_values(list(own), lambda s: sum(own[p] for p in s))
    assert phi == pytest.approx(own)


def test_complements_split_equally():
    """Both needed (an AND game): LOO would give each the full value."""
    phi = shapley_values(["a", "b"], lambda s: 10.0 if s == {"a", "b"} else 0.0)
    assert phi == pytest.approx({"a": 5.0, "b": 5.0})


def test_substitutes_split_equally():
    """Either suffices (an OR game): LOO would give each nothing."""
    phi = shapley_values(["a", "b"], lambda s: 10.0 if s else 0.0)
    assert phi == pytest.approx({"a": 5.0, "b": 5.0})


def test_veto_player_and_null_player():
    # a is necessary, b and c substitute for each other, d never matters.
    def v(s):
        return 12.0 if "a" in s and ("b" in s or "c" in s) else 0.0

    phi = shapley_values(["a", "b", "c", "d"], v)
    assert phi == pytest.approx({"a": 8.0, "b": 2.0, "c": 2.0, "d": 0.0})


def test_baseline_is_not_distributed():
    phi = shapley_values(["a", "b"], lambda s: 4.0 + 2.0 * len(s))
    assert sum(phi.values()) == pytest.approx(4.0)  # v(all) - v(empty)


@pytest.mark.parametrize("seed", range(5))
def test_matches_the_permutation_definition_on_random_games(seed):
    """Average marginal contribution over all orderings (the definition)."""
    rng = random.Random(seed)
    players = list(range(5))
    worth = {
        frozenset(c): rng.uniform(-1, 3)
        for r in range(6)
        for c in itertools.combinations(players, r)
    }
    phi = shapley_values(players, worth.__getitem__)
    expected = dict.fromkeys(players, 0.0)
    for order in itertools.permutations(players):
        seen: frozenset[int] = frozenset()
        for p in order:
            expected[p] += worth[seen | {p}] - worth[seen]
            seen = seen | {p}
    n_orders = math.factorial(len(players))
    assert phi == pytest.approx({p: v / n_orders for p, v in expected.items()})
    assert sum(phi.values()) == pytest.approx(worth[frozenset(players)] - worth[frozenset()])


def test_rejects_bad_input():
    with pytest.raises(ValueError, match="distinct"):
        shapley_values(["a", "a"], lambda s: 0.0)
    with pytest.raises(ValueError, match="too many"):
        shapley_values(list(range(13)), lambda s: 0.0)
