"""Deterministic simulation of a B2B marketing funnel, with ground truth.

The simulation produces a *world*: campaigns, leads and their true
campaign touches, funnel milestones, and opportunities, each with the
dates on which they happen and on which they become visible to the CRM.
``campaign_attribution.extract`` renders the CRM state of that world on
any extract date; ``generate_all`` returns the state on the snapshot date.

How leads move through the funnel (the "true" causal model):

  * A lead is created by its first campaign response, then may be touched
    by further campaigns (quick, standard, or long nurture journeys).
  * Each touch independently advances the lead one stage
    (lead -> MQL -> opportunity) with probability
    ``lift(campaign) * (0.5 + fit) * stage_multiplier``.
  * After its touches, a lead can still advance without marketing
    ("baseline" sales follow-up). Rule-based attribution credits those
    conversions to the preceding touches anyway, which is one of the biases
    the project measures.
  * Outbound leads (created by sales) have no campaign touches at all, so
    their opportunities are legitimately unattributable.

Ground truth: for every campaign a lead touched, the lead's journey is
replayed WITHOUT that campaign using the same random draws (common random
numbers). The draws are structured so that outcomes are monotone in the
set of touches: removing a campaign can never create an opportunity or
make a milestone happen sooner. The difference in outcome is the campaign's true incremental
contribution for that lead. Summed over leads this gives each campaign's
true incremental opportunities, pipeline and won revenue, which real CRM
data never reveals, and against which attribution models are scored.

Every random draw comes from a per-campaign or per-lead RNG seeded from
(seed, id), so adding leads never changes existing ones and the output is
identical across runs and platforms.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from itertools import accumulate
from typing import Any

import numpy as np

from campaign_attribution.profiles import (
    AS_OF_DATE,
    CATEGORIES,
    CHANNEL_PROFILES,
    OPEN_STAGES,
    SEGMENT_ECONOMICS,
    GeneratorConfig,
)

__all__ = [
    "AS_OF_DATE",
    "CATEGORIES",
    "OPEN_STAGES",
    "GeneratorConfig",
    "World",
    "generate_all",
    "simulate_world",
]

# Synthetic, obviously-fake company and person tokens.
_COMPANY_PREFIX = [
    "Acme", "Globex", "Initech", "Umbrella", "Soylent", "Hooli", "Vandelay",
    "Stark", "Wayne", "Wonka", "Cyberdyne", "Tyrell", "Gekko", "Oscorp",
]  # fmt: skip
_COMPANY_SUFFIX = ["Labs", "Systems", "Analytics", "Group", "Digital", "Cloud", "Works"]
_FIRST_NAMES = [
    "Avery", "Blake", "Casey", "Drew", "Emerson", "Finley", "Gray", "Harper",
    "Indigo", "Jordan", "Kai", "Logan", "Morgan", "Noel", "Quinn", "Riley",
    "Sage", "Taylor", "Val", "Wren",
]  # fmt: skip
_LAST_NAMES = [
    "Adler", "Boone", "Crane", "Dunn", "Ellis", "Frost", "Grant", "Hale",
    "Irwin", "Judd", "Keller", "Lowe", "Mercer", "Nash", "Odom", "Pike",
    "Reese", "Shaw", "Tate", "Vaughn",
]  # fmt: skip
_TITLES = [
    "Marketing Manager", "Demand Gen Lead", "VP Marketing", "Growth Analyst",
    "Director of Ops", "RevOps Manager", "CMO", "Marketing Analyst",
]  # fmt: skip
_UNQUALIFIED_STATUSES = ["New", "Working", "Nurture", "Disqualified"]


def _rng(seed: int, kind: str, key: int) -> random.Random:
    # String seeds are hashed with SHA-512 by random.Random, so this is
    # deterministic across processes and platforms (unlike hash()).
    return random.Random(f"{seed}:{kind}:{key}")


def _days(n: float) -> timedelta:
    return timedelta(days=int(n))


# ---------------------------------------------------------------------------
# World objects
# ---------------------------------------------------------------------------


@dataclass
class Campaign:
    campaign_id: int
    channel: str
    channel_label: str  # how the channel is spelled in the CRM (may be dirty)
    campaign_name: str
    campaign_type: str
    start_date: date
    end_date: date
    created_date: date
    budget_usd: float
    revised_budget_usd: float | None
    budget_revised_date: date | None
    lift: float  # true per-touch lift (simulation only)
    volume: float  # relative lead volume (simulation only)

    def live_window(self, as_of: date) -> tuple[date, date] | None:
        end = min(self.end_date, as_of)
        return (self.start_date, end) if end >= self.start_date else None


@dataclass(slots=True)  # millions of instances at benchmark scale
class Touch:
    campaign_id: int
    touch_date: date
    recorded: bool = True  # False when lost by tracking (still causal)
    campaign_member_id: int | None = None


@dataclass(slots=True)  # millions of instances at benchmark scale
class Opportunity:
    opportunity_id: int
    created_date: date
    amount_usd: float
    revised_amount_usd: float | None
    amount_revised_date: date | None
    planned_close_date: date
    actual_close_date: date
    is_won_at_close: bool
    slip_days: int


@dataclass(slots=True)  # millions of instances at benchmark scale
class Lead:
    lead_id: int
    first_name: str
    last_name: str
    email: str
    company: str
    title: str
    lead_source: str | None
    company_segment: str
    created_date: date
    fit: float  # ICP fit in [0, 1] (simulation only)
    unqualified_status: str
    touches: list[Touch] = field(default_factory=list)
    mql_date: date | None = None
    opportunity: Opportunity | None = None
    contact_id: int | None = None


@dataclass(slots=True)  # millions of instances at benchmark scale
class MemberVersion:
    """One delivery of a campaign_member row by the CRM sync."""

    campaign_member_id: int
    campaign_id: int
    lead_id: int
    member_status: str
    touch_date: date
    created_date: date
    last_modified_date: date
    available_date: date  # when this version reaches the warehouse


@dataclass
class World:
    config: GeneratorConfig
    campaigns: list[Campaign]
    leads: list[Lead]
    member_versions: list[MemberVersion]
    ground_truth: list[dict[str, Any]]


# ---------------------------------------------------------------------------
# Campaigns
# ---------------------------------------------------------------------------


def _dirty_label(channel: str, rng: random.Random) -> str:
    variant = rng.randrange(3)
    if variant == 0:
        return channel.upper()
    if variant == 1:
        return f" {channel.lower()} "
    return channel.replace(" ", "  ")


def _build_campaigns(cfg: GeneratorConfig) -> list[Campaign]:
    channels = list(CHANNEL_PROFILES)
    picker = _rng(cfg.seed, "campaign-mix", 0)
    # Every channel at least once, the rest weighted towards the channels
    # marketing teams typically run many campaigns on.
    mix_weights = [3, 1.5, 2, 2, 3, 3.5, 1.5, 0.5]
    assigned = channels + picker.choices(channels, weights=mix_weights, k=cfg.n_campaigns - 8)

    campaigns = []
    for cid, channel in enumerate(assigned, start=1):
        rng = _rng(cfg.seed, "campaign", cid)
        prof = CHANNEL_PROFILES[channel]
        duration = rng.randint(*prof.duration_days)
        start = cfg.as_of - _days(rng.randint(30, cfg.history_days))
        end = start + _days(duration)
        budget = float(rng.randint(*prof.budget_k) * 1000)
        revised_budget = revised_date = None
        if rng.random() < 0.3 and duration > 14:
            revised_budget = float(round(budget * rng.uniform(0.7, 1.4), -3))
            revised_date = start + _days(rng.randint(7, duration))
        label = channel
        if rng.random() < cfg.dirty_channel_label_rate:
            label = _dirty_label(channel, rng)
        campaigns.append(
            Campaign(
                campaign_id=cid,
                channel=channel,
                channel_label=label,
                campaign_name=f"{channel} {start.year}-Q{(start.month - 1) // 3 + 1} #{cid}",
                campaign_type=rng.choice(prof.campaign_types),
                start_date=start,
                end_date=end,
                created_date=start - _days(rng.randint(3, 21)),
                budget_usd=budget,
                revised_budget_usd=revised_budget,
                budget_revised_date=revised_date,
                # Campaign-level heterogeneity: some campaigns flop, some shine.
                lift=prof.lift * rng.lognormvariate(0.0, 0.5),
                volume=rng.lognormvariate(0.0, 0.6),
            )
        )
    return campaigns


# ---------------------------------------------------------------------------
# Lead journeys
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _Draws:
    """Per-lead random draws, fixed up front so counterfactual replays of
    the journey reuse exactly the same randomness (common random numbers)."""

    # One draw per touch per stage transition. Keeping them separate makes
    # outcomes monotone in the touch set: removing a touch can delay a lead
    # but never move it further down the funnel, so true incremental
    # opportunity counts are never negative.
    touch_u: list[tuple[float, float]]
    # One lag per stage (not per touch), and baseline lags at least as long
    # as touch-driven ones: removing a touch can then only make every
    # milestone date later, never earlier, so the snapshot cutoff cannot
    # turn a removal into a gain either.
    mql_lag: int
    opp_lag: int
    base_mql_u: float
    base_opp_u: float
    base_mql_lag: int
    base_opp_lag: int
    amount_z: float
    cycle_u: float
    slip_u: float
    win_u: float
    revision_u: float
    revision_factor: float
    open_slip_days: int


def _draws(rng: random.Random, n_touches: int) -> _Draws:
    return _Draws(
        touch_u=[(rng.random(), rng.random()) for _ in range(n_touches)],
        mql_lag=rng.randint(0, 7),
        opp_lag=rng.randint(3, 21),
        base_mql_u=rng.random(),
        base_opp_u=rng.random(),
        base_mql_lag=rng.randint(7, 45),
        base_opp_lag=rng.randint(21, 60),
        amount_z=rng.gauss(0.0, 1.0),
        cycle_u=rng.random(),
        slip_u=rng.random(),
        win_u=rng.random(),
        revision_u=rng.random(),
        revision_factor=rng.uniform(0.7, 1.3),
        open_slip_days=rng.randint(7, 60),
    )


class _CampaignIndex:
    """Per-world campaign data the journey sampler needs, computed once.

    Sampling a journey used to rebuild every campaign's live window and
    weight for every lead, then scan all campaigns for every nurture touch:
    O(leads x campaigns) in pure Python, the generator's bottleneck at
    scale (docs/benchmarks). The scan is now vectorised with numpy, and the
    draws are bit-identical to the original ``random.choices`` calls:
    ``np.cumsum`` accumulates left to right exactly like
    ``itertools.accumulate``, and ``searchsorted(side="right")`` is the
    ``bisect_right`` that ``random.choices`` uses.
    """

    def __init__(self, cfg: GeneratorConfig, campaigns: list[Campaign]) -> None:
        self.live = [(c, w) for c in campaigns if (w := c.live_window(cfg.as_of)) is not None]
        acq_weights = [
            CHANNEL_PROFILES[c.channel].acquisition_weight
            * c.volume
            * math.sqrt((w[1] - w[0]).days + 1)
            for c, w in self.live
        ]
        self.acq_cum = list(accumulate(acq_weights))
        self.position = {c.campaign_id: i for i, (c, _) in enumerate(self.live)}
        nurture = [CHANNEL_PROFILES[c.channel].nurture_weight for c, _ in self.live]
        self.nurture_ok = np.array([n != 0 for n in nurture], dtype=bool)
        self.weight = np.array([n * c.volume for n, (c, _) in zip(nurture, self.live, strict=True)])
        self.start = np.array([w[0].toordinal() for _, w in self.live], dtype=np.int64)
        self.end = np.array([w[1].toordinal() for _, w in self.live], dtype=np.int64)


def _journey(cfg: GeneratorConfig, index: _CampaignIndex, rng: random.Random) -> list[Touch]:
    """Pick the acquisition touch and the follow-up nurture touches."""
    first, (w_start, w_end) = rng.choices(index.live, cum_weights=index.acq_cum)[0]
    first_date = w_start + _days(rng.randint(0, (w_end - w_start).days))
    touches = [Touch(first.campaign_id, first_date)]

    kind = rng.choices(["quick", "standard", "long"], weights=cfg.journey_mix)[0]
    n_extra = {
        "quick": rng.randint(0, 1),
        "standard": rng.randint(1, 3),
        "long": rng.randint(3, 8),
    }[kind]
    allowed = index.nurture_ok.copy()
    allowed[index.position[first.campaign_id]] = False
    prev = first_date
    as_of = cfg.as_of.toordinal()
    for _ in range(n_extra):
        # Campaigns live between the day after the previous touch and the
        # nurture horizon, not yet touched, in a nurturing channel.
        horizon_end = min(prev.toordinal() + cfg.nurture_horizon_days, as_of)
        lo = np.maximum(index.start, prev.toordinal() + 1)
        hi = np.minimum(index.end, horizon_end)
        candidates = np.flatnonzero(allowed & (lo <= hi))
        if candidates.size == 0:
            break
        cum = np.cumsum(index.weight[candidates])
        # random.choices: bisect_right(cum, random() * total, 0, n - 1)
        pick = min(
            int(np.searchsorted(cum, rng.random() * (float(cum[-1]) + 0.0), side="right")),
            candidates.size - 1,
        )
        i = int(candidates[pick])
        lo_date, hi_date = date.fromordinal(int(lo[i])), date.fromordinal(int(hi[i]))
        prev = lo_date + _days(rng.randint(0, (hi_date - lo_date).days))
        allowed[i] = False
        touches.append(Touch(index.live[i][0].campaign_id, prev))
    return touches


def _milestones(
    cfg: GeneratorConfig,
    lead_created: date,
    fit: float,
    touches: list[Touch],
    draws: _Draws,
    lifts: dict[int, float],
    outbound: bool,
    excluded_campaign: int | None = None,
) -> tuple[date | None, date | None]:
    """Replay the lead's funnel progression; return (mql_date, opp_date).

    ``excluded_campaign`` removes that campaign's touches (the
    counterfactual). Milestones dated after the snapshot have not happened.
    """
    stage = 0
    mql_date = opp_date = None
    # Sales follow-up is anchored on the whole journey, so it does not move
    # when a campaign is removed in the counterfactual.
    journey_end = touches[-1].touch_date if touches else lead_created
    fit_factor = 0.5 + fit
    cumulative = cfg.touch_effect_mode == "cumulative"
    exposure = 0.0
    for i, touch in enumerate(touches):
        if touch.campaign_id == excluded_campaign:
            continue
        if stage >= 2:
            break
        mult = cfg.mql_multiplier if stage == 0 else cfg.opportunity_multiplier
        if cumulative:
            # One threshold per lead and stage (the first touch's draws, so
            # it is the same in every counterfactual): removing any touch
            # lowers later exposure, so milestones only move later.
            exposure += lifts[touch.campaign_id] * fit_factor * mult
            fired = draws.touch_u[0][stage] < 1.0 - math.exp(-exposure)
        else:
            fired = draws.touch_u[i][stage] < min(
                0.95, lifts[touch.campaign_id] * fit_factor * mult
            )
        if fired:
            if stage == 0:
                mql_date = touch.touch_date + _days(draws.mql_lag)
            else:
                opp_date = max(touch.touch_date, mql_date) + _days(draws.opp_lag)
            stage += 1
            exposure = 0.0

    # Conversions without (further) marketing help: sales follow-up.
    base_mql = cfg.outbound_mql_rate if outbound else cfg.baseline_mql_rate
    base_opp = cfg.outbound_opportunity_rate if outbound else cfg.baseline_opportunity_rate
    if stage == 0 and draws.base_mql_u < min(0.95, base_mql * fit_factor):
        mql_date = journey_end + _days(draws.base_mql_lag)
        stage = 1
    if stage == 1 and draws.base_opp_u < min(0.95, base_opp * fit_factor):
        opp_date = max(journey_end, mql_date) + _days(draws.base_opp_lag)
        stage = 2

    if mql_date is not None and mql_date > cfg.as_of:
        return None, None
    if opp_date is not None and opp_date > cfg.as_of:
        opp_date = None
    return mql_date, opp_date


def _opportunity(
    opp_id: int,
    created: date,
    segment: str,
    fit: float,
    d: _Draws,
    cycle_multiplier: float = 1.0,
) -> Opportunity:
    median, (cycle_lo, cycle_hi), base_win = SEGMENT_ECONOMICS[segment]
    amount = max(1000.0, round(median * math.exp(0.55 * d.amount_z) / 500) * 500)
    planned = round((cycle_lo + int(d.cycle_u * (cycle_hi - cycle_lo))) * cycle_multiplier)
    actual = int(planned * (0.85 + 0.75 * d.slip_u))  # most deals slip
    revised = revised_on = None
    if d.revision_u < 0.3:
        revised = max(1000.0, round(amount * d.revision_factor / 500) * 500)
        revised_on = created + _days(planned // 2)
    return Opportunity(
        opportunity_id=opp_id,
        created_date=created,
        amount_usd=amount,
        revised_amount_usd=revised,
        amount_revised_date=revised_on,
        planned_close_date=created + _days(planned),
        actual_close_date=created + _days(max(actual, 1)),
        is_won_at_close=d.win_u < min(0.9, base_win * (0.6 + fit)),
        slip_days=d.open_slip_days,
    )


def _opportunity_value(
    cfg: GeneratorConfig, opp_date: date | None, segment: str, fit: float, d: _Draws
) -> tuple[int, float, float]:
    """(opportunities, pipeline, won revenue) a lead contributes by the snapshot."""
    if opp_date is None:
        return 0, 0.0, 0.0
    opp = _opportunity(0, opp_date, segment, fit, d, cfg.sales_cycle_multiplier)
    amount = (
        opp.revised_amount_usd
        if opp.amount_revised_date and opp.amount_revised_date <= cfg.as_of
        else opp.amount_usd
    )
    won = amount if opp.is_won_at_close and opp.actual_close_date <= cfg.as_of else 0.0
    return 1, amount, won


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def simulate_world(cfg: GeneratorConfig | None = None) -> World:
    """Run the full simulation for ``cfg`` and return the world."""
    cfg = cfg or GeneratorConfig()
    campaigns = _build_campaigns(cfg)
    index = _CampaignIndex(cfg, campaigns)
    lifts = {c.campaign_id: c.lift for c in campaigns}
    truth = {
        c.campaign_id: {"opportunities": 0.0, "pipeline": 0.0, "won": 0.0, "touched_leads": 0}
        for c in campaigns
    }

    leads: list[Lead] = []
    opp_id = contact_id = member_id = 0
    for lid in range(1, cfg.n_leads + 1):
        rng = _rng(cfg.seed, "lead", lid)
        first, last = rng.choice(_FIRST_NAMES), rng.choice(_LAST_NAMES)
        company = f"{rng.choice(_COMPANY_PREFIX)} {rng.choice(_COMPANY_SUFFIX)}"
        outbound = rng.random() < cfg.outbound_lead_share

        if outbound:
            touches: list[Touch] = []
            created = cfg.as_of - _days(rng.randint(1, cfg.history_days))
            lead_source: str | None = "Cold Outreach"
            enterprise_bias = 0.1
        else:
            touches = _journey(cfg, index, rng)
            created = touches[0].touch_date
            first_channel = campaigns[touches[0].campaign_id - 1].channel
            lead_source = CHANNEL_PROFILES[first_channel].lead_source
            enterprise_bias = CHANNEL_PROFILES[first_channel].enterprise_bias
        if rng.random() < cfg.missing_lead_source_rate:
            lead_source = None

        p_ent = 0.08 + enterprise_bias
        segment = rng.choices(
            ["SMB", "Mid-Market", "Enterprise"], weights=[1 - p_ent - 0.3, 0.3, p_ent]
        )[0]
        fit = rng.betavariate(2, 4)
        if lead_source == "Referral":
            fit = min(1.0, fit + 0.15)

        # Tracking loss: the touch happened (and influenced the lead) but
        # the CRM never recorded it. The first touch created the lead, so
        # it is always recorded.
        for touch in touches[1:]:
            touch.recorded = rng.random() >= cfg.tracking_loss_rate

        draws = _draws(rng, len(touches))
        mql_date, opp_date = _milestones(cfg, created, fit, touches, draws, lifts, outbound)

        lead = Lead(
            lead_id=lid,
            first_name=first,
            last_name=last,
            email=f"{first.lower()}.{last.lower()}{lid}@{company.lower().replace(' ', '')}.example",
            company=company,
            title=rng.choice(_TITLES),
            lead_source=lead_source,
            company_segment=segment,
            created_date=created,
            fit=fit,
            unqualified_status=rng.choice(_UNQUALIFIED_STATUSES),
            touches=touches,
            mql_date=mql_date,
        )
        if opp_date is not None:
            opp_id += 1
            contact_id += 1
            lead.opportunity = _opportunity(
                opp_id, opp_date, segment, fit, draws, cfg.sales_cycle_multiplier
            )
            lead.contact_id = contact_id

        # Ground truth: replay without each touched campaign.
        actual = _opportunity_value(cfg, opp_date, segment, fit, draws)
        for cid in {t.campaign_id for t in touches}:
            _, cf_opp = _milestones(cfg, created, fit, touches, draws, lifts, outbound, cid)
            cf = _opportunity_value(cfg, cf_opp, segment, fit, draws)
            row = truth[cid]
            row["opportunities"] += actual[0] - cf[0]
            row["pipeline"] += actual[1] - cf[1]
            row["won"] += actual[2] - cf[2]
            row["touched_leads"] += 1

        for touch in touches:
            if touch.recorded:
                member_id += 1
                touch.campaign_member_id = member_id
        leads.append(lead)

    members = _member_versions(cfg, campaigns, leads)
    ground_truth = [
        {
            "campaign_id": cid,
            "true_lift": lifts[cid],
            "touched_leads": row["touched_leads"],
            "true_incremental_opportunities": row["opportunities"],
            "true_incremental_pipeline_usd": row["pipeline"],
            "true_incremental_won_revenue_usd": row["won"],
        }
        for cid, row in truth.items()
    ]
    return World(cfg, campaigns, leads, members, ground_truth)


def _member_versions(
    cfg: GeneratorConfig, campaigns: list[Campaign], leads: list[Lead]
) -> list[MemberVersion]:
    """CRM deliveries of campaign_member rows: late syncs, status updates
    and duplicate re-deliveries."""
    versions: list[MemberVersion] = []
    for lead in leads:
        for touch in lead.touches:
            if not touch.recorded:
                continue
            mid = touch.campaign_member_id
            rng = _rng(cfg.seed, "member", mid)
            prof = CHANNEL_PROFILES[campaigns[touch.campaign_id - 1].channel]
            lag = rng.randint(7, 45) if rng.random() < cfg.late_arrival_rate else rng.randint(0, 2)
            created = touch.touch_date + _days(lag)
            first = MemberVersion(
                mid,
                touch.campaign_id,
                lead.lead_id,
                prof.member_status,
                touch.touch_date,
                created,
                created,
                created,
            )
            versions.append(first)
            latest = first
            if prof.upgrades_to and rng.random() < 0.6:
                modified = created + _days(rng.randint(1, 14))
                latest = MemberVersion(
                    mid,
                    touch.campaign_id,
                    lead.lead_id,
                    prof.upgrades_to,
                    touch.touch_date,
                    created,
                    modified,
                    modified,
                )
                versions.append(latest)
            if rng.random() < cfg.duplicate_delivery_rate:
                # Identical content delivered again by a later sync.
                resend = replace(
                    latest, available_date=latest.available_date + _days(rng.randint(1, 30))
                )
                versions.append(resend)
    return versions


def generate_all(
    seed: int = 42,
    n_campaigns: int = 30,
    n_leads: int = 20_000,
    as_of: date = AS_OF_DATE,
    **overrides: Any,
) -> dict[str, list[dict[str, Any]]]:
    """Simulate and return the raw CRM tables as of ``as_of``.

    Keys are raw table names; ``sim_campaign_ground_truth`` holds the
    simulation-only ground truth (never part of a real CRM extract).
    Extra keyword arguments override GeneratorConfig fields.
    """
    from campaign_attribution.extract import render_extract

    cfg = GeneratorConfig(
        seed=seed, n_campaigns=n_campaigns, n_leads=n_leads, as_of=as_of, **overrides
    )
    world = simulate_world(cfg)
    tables = render_extract(world, as_of)
    tables["sim_campaign_ground_truth"] = world.ground_truth
    return tables
