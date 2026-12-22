"""Exact Shapley values of a small cooperative game.

Used by the generator to split each lead's simulated incremental pipeline
among the campaigns that touched it. Deliberately independent of every
attribution model: it only needs a value function v(S), "what the lead
would have produced had only the campaigns in S run", which the generator
gets by replaying the lead's journey with the other campaigns removed.

Why Shapley next to leave-one-out (LOO), the generator's primary truth:
LOO credits a campaign with what is lost when it alone is removed. When
touches substitute for each other (either would have converted the lead)
LOO gives both nothing; when they complement each other (both needed) LOO
gives both the full value. LOO totals therefore do not add up to the
pipeline marketing created, while attribution models split exactly 100%
of it. The Shapley value is the unique split that adds up (efficiency),
treats interchangeable campaigns alike (symmetry), gives nothing to a
campaign that never changes the outcome (null player) and is additive
across games, which makes it the like-for-like target for an attribution
model's credit shares.

    phi_i = sum over S not containing i of
            |S|! (n - |S| - 1)! / n!  *  (v(S + {i}) - v(S))

Cost is n * 2^n value evaluations, fine for the at most nine campaigns of
a simulated journey; ``MAX_PLAYERS`` guards against misuse.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Sequence
from math import factorial
from typing import TypeVar

MAX_PLAYERS = 12

P = TypeVar("P", bound=Hashable)  # PEP 695 syntax needs Python 3.12; 3.11 is supported


def shapley_values(players: Sequence[P], value: Callable[[frozenset[P]], float]) -> dict[P, float]:
    """Exact Shapley value of every player of the game ``value``.

    ``value`` maps a coalition (frozenset of players) to its worth; it is
    called once per coalition. The empty coalition's worth is the baseline
    that is NOT distributed: the values sum to v(all) - v(empty).
    """
    n = len(players)
    if len(set(players)) != n:
        raise ValueError("players must be distinct")
    if n > MAX_PLAYERS:
        raise ValueError(f"exact Shapley values need 2^n evaluations; {n} players is too many")
    worth = [0.0] * (1 << n)
    for mask in range(1 << n):
        worth[mask] = value(frozenset(p for j, p in enumerate(players) if mask >> j & 1))
    weight = [factorial(s) * factorial(n - s - 1) / factorial(n) for s in range(n)]
    out = {}
    for i, p in enumerate(players):
        bit = 1 << i
        total = 0.0
        for mask in range(1 << n):
            if not mask & bit:
                total += weight[mask.bit_count()] * (worth[mask | bit] - worth[mask])
        out[p] = total
    return out
