"""First-order Markov chain attribution (removal effects), in pure Python.

Rule-based attribution only looks at journeys that ended in an
opportunity, so a campaign that touches many leads who never convert is
never penalised for it (survivorship bias). The Markov model learns from
converting AND non-converting journeys:

  * States are campaigns plus START, CONVERSION and NULL (no conversion).
  * Transition probabilities are estimated from observed journeys:
    START -> first campaign -> ... -> last campaign -> CONVERSION | NULL.
  * P(conversion) is the absorption probability into CONVERSION from START.
  * The removal effect of campaign k is the relative drop in P(conversion)
    when every transition into k is redirected to NULL:
        RE_k = 1 - P(conversion | k removed) / P(conversion)
  * A campaign's Markov weight is its removal effect normalised over all
    campaigns. Removing states can only remove paths to CONVERSION, so
    every removal effect is in [0, 1].

Computation. Removing k only removes the converting paths that pass
through k, so by the strong Markov property

    P(conversion | k removed) = P(conversion) - h(START -> k) * a(k)

where a(k) is the absorption probability into CONVERSION starting from k
and h(START -> k) the probability of ever reaching k. With the
fundamental matrix G = (I - Q)^-1 of the transient states,
h(START -> k) = G[START, k] / G[k, k] and a = G r. One matrix inversion
therefore yields every removal effect: O(n^3) for n campaigns instead of
n + 1 separate solves, O(n^4), which took ~2 minutes at 200 campaigns and
would take hours at 400 (docs/benchmarks). ``removal_effects_reference``
keeps the direct method (one solve per removed campaign) as an
independent check of the closed form.

The model is a statistical estimate: it assumes the next step depends
only on the current campaign (first order) and treats correlation along
journeys as contribution. It is used here as a data-driven comparison
point for the rule-based models, not as a causal truth.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import numpy as np

START, CONVERSION, NULL = "__start__", "__conversion__", "__null__"


@dataclass(frozen=True)
class MarkovResult:
    conversion_probability: float
    removal_effects: dict[int, float]  # campaign_id -> removal effect in [0, 1]
    weights: dict[int, float]  # campaign_id -> normalised share (sums to 1)
    journeys: int
    conversions: int


def _transition_counts(
    journeys: Iterable[tuple[Sequence[int], bool]],
) -> tuple[dict[object, dict[object, float]], int, int]:
    counts: dict[object, dict[object, float]] = defaultdict(lambda: defaultdict(float))
    n = conversions = 0
    for path, converted in journeys:
        if not path:
            continue
        n += 1
        conversions += bool(converted)
        states = [START, *path, CONVERSION if converted else NULL]
        for a, b in zip(states, states[1:], strict=False):
            counts[a][b] += 1.0
    return counts, n, conversions


def _absorption_probability(
    counts: dict[object, dict[object, float]], removed: object | None = None
) -> float:
    """P(reach CONVERSION from START), with ``removed`` redirected to NULL.

    Solves (I - Q) x = r for the transient states by Gauss-Jordan
    elimination with partial pivoting; Q holds transient-to-transient
    transition probabilities and r the one-step conversion probabilities.
    """
    # Canonical state order (START, then campaign ids ascending): the
    # elimination order then does not depend on the order journeys arrive
    # in, so results are bit-for-bit reproducible across runs.
    transient = [s for s in _transient_states(counts) if s != removed]
    index = {s: i for i, s in enumerate(transient)}
    n = len(transient)
    # Augmented matrix [I - Q | r].
    m = [[0.0] * (n + 1) for _ in range(n)]
    for s in transient:
        i = index[s]
        m[i][i] = 1.0
        total = sum(counts[s].values())
        for t, c in counts[s].items():
            p = c / total
            if t == CONVERSION:
                m[i][n] += p
            elif t in index:  # NULL, removed state and sinks absorb to 0
                m[i][index[t]] -= p
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[pivot][col]) < 1e-15:
            continue  # state cannot be left: contributes nothing
        m[col], m[pivot] = m[pivot], m[col]
        div = m[col][col]
        m[col] = [v / div for v in m[col]]
        for r in range(n):
            if r != col and m[r][col] != 0.0:
                f = m[r][col]
                m[r] = [a - f * b for a, b in zip(m[r], m[col], strict=True)]
    return m[index[START]][n] if START in index else 0.0


def _transient_states(counts: dict[object, dict[object, float]]) -> list[object]:
    # Canonical order (START, then campaign ids ascending): the result does
    # not depend on the order journeys arrive in, so it is bit-for-bit
    # reproducible across rebuilds.
    return sorted(counts, key=lambda s: (0, 0) if s == START else (1, s))


def removal_effects(journeys: Iterable[tuple[Sequence[int], bool]]) -> MarkovResult:
    """Fit the chain on (campaign path, converted) journeys.

    Paths must be ordered campaign ids; empty paths are ignored.
    """
    counts, n, conversions = _transition_counts(journeys)
    campaigns = sorted(
        {s for s in counts if isinstance(s, int)}
        | {t for d in counts.values() for t in d if isinstance(t, int)}
    )
    if conversions == 0:
        zero = dict.fromkeys(campaigns, 0.0)
        return MarkovResult(0.0, zero, dict(zero), n, 0)

    transient = _transient_states(counts)
    index = {s: i for i, s in enumerate(transient)}
    size = len(transient)
    a_matrix = np.eye(size)  # I - Q
    r = np.zeros(size)  # one-step conversion probabilities
    for s in transient:
        i = index[s]
        total = sum(counts[s].values())
        for t, c in counts[s].items():
            if t == CONVERSION:
                r[i] += c / total
            elif t in index:  # NULL and sinks absorb to 0
                a_matrix[i, index[t]] -= c / total
    g = np.linalg.inv(a_matrix)  # fundamental matrix: expected visits
    absorb = g @ r  # P(CONVERSION | start in state)
    start = index[START]
    base = float(absorb[start])

    effects = {}
    for c in campaigns:
        k = index.get(c)
        if k is None:  # only ever a target, never left: no path through it converts
            effects[c] = 0.0
            continue
        through = g[start, k] / g[k, k] * absorb[k]  # P(visit k and convert)
        effect = float(through / base)
        # Clamp float noise: exact zeros (campaigns only on failed journeys)
        # can come out as +-1e-17 after the inversion.
        effects[c] = 0.0 if effect < 1e-12 else min(1.0, effect)
    total = sum(effects.values())
    weights = {c: (e / total if total > 0 else 0.0) for c, e in effects.items()}
    return MarkovResult(base, effects, weights, n, conversions)


def removal_effects_reference(journeys: Iterable[tuple[Sequence[int], bool]]) -> MarkovResult:
    """The direct method: re-solve the chain with each campaign removed.

    O(n^4) in pure Python; kept to cross-check ``removal_effects`` in tests.
    """
    counts, n, conversions = _transition_counts(journeys)
    campaigns = sorted(
        {s for s in counts if isinstance(s, int)}
        | {t for d in counts.values() for t in d if isinstance(t, int)}
    )
    if conversions == 0:
        zero = dict.fromkeys(campaigns, 0.0)
        return MarkovResult(0.0, zero, dict(zero), n, 0)

    base = _absorption_probability(counts)
    effects = {
        c: max(0.0, 1.0 - _absorption_probability(counts, removed=c) / base) for c in campaigns
    }
    total = sum(effects.values())
    weights = {c: (e / total if total > 0 else 0.0) for c, e in effects.items()}
    return MarkovResult(base, effects, weights, n, conversions)
