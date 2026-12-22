"""Controlled vocabularies, channel behaviour profiles and generator settings.

The channel profiles encode the *true* (simulated) behaviour of each
marketing channel: how many leads it creates, how often it touches
existing leads, how strongly a touch moves a lead down the funnel, and
which customers it attracts. Attribution models never see these
parameters; they only see the CRM records the simulation produces. That
separation is what lets the project score attribution models against a
known ground truth.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

# Snapshot date of the synthetic CRM extract. Nothing is dated after it.
# dbt reads the same date from the ``as_of_date`` var in dbt_project.yml;
# python_tests/test_generator.py checks that the two stay in sync.
AS_OF_DATE = date(2026, 10, 24)

# ---------------------------------------------------------------------------
# Controlled vocabularies (the source of truth for dbt accepted_values tests).
# ---------------------------------------------------------------------------
CATEGORIES: dict[str, list[str]] = {
    "channel": [
        "Email",
        "Paid Search",
        "Paid Social",
        "Webinar",
        "Content Syndication",
        "Organic Search",
        "Events",
        "Referral",
    ],
    "campaign_type": ["Inbound", "Outbound", "Nurture", "Field", "Partner"],
    "lead_source": [
        "Website",
        "Webinar",
        "Trade Show",
        "Content",
        "Referral",
        "Cold Outreach",
        "Social",
    ],
    "lead_status": [
        "New",
        "Working",
        "Nurture",
        "MQL",
        "Converted",
        "Disqualified",
    ],
    "member_status": [
        "Sent",
        "Delivered",
        "Opened",
        "Clicked",
        "Responded",
        "Registered",
        "Attended",
    ],
    "opportunity_stage": [
        "Prospecting",
        "Qualification",
        "Proposal",
        "Negotiation",
        "Closed Won",
        "Closed Lost",
    ],
    "company_segment": ["SMB", "Mid-Market", "Enterprise"],
}

# Opportunity stages that mean the deal is still open, in pipeline order.
OPEN_STAGES: list[str] = [s for s in CATEGORIES["opportunity_stage"] if not s.startswith("Closed")]


@dataclass(frozen=True)
class ChannelProfile:
    """True behaviour of a marketing channel in the simulation."""

    budget_k: tuple[int, int]  # campaign budget range, thousands of USD
    duration_days: tuple[int, int]  # campaign running window length
    acquisition_weight: float  # relative share of NEW leads it creates
    nurture_weight: float  # relative likelihood of touching EXISTING leads
    lift: float  # true per-touch chance of advancing a lead one stage
    enterprise_bias: float  # extra probability a lead it creates is Enterprise
    lead_source: str  # lead_source recorded on leads it creates
    campaign_types: tuple[str, ...]
    member_status: str  # status recorded when the touch happens
    upgrades_to: str | None = None  # later status update (e.g. Registered -> Attended)


# The profiles deliberately create the situations attribution has to cope
# with: high-volume / low-quality channels (Paid Social, Content Syndication),
# low-volume / high-value channels (Events, Referral), cheap channels that
# touch almost every converting lead late in the journey (Email), and
# near-free always-on channels (Organic Search).
CHANNEL_PROFILES: dict[str, ChannelProfile] = {
    "Paid Social": ChannelProfile(
        budget_k=(40, 160),
        duration_days=(30, 90),
        acquisition_weight=3.0,
        nurture_weight=0.6,
        lift=0.015,
        enterprise_bias=0.0,
        lead_source="Social",
        campaign_types=("Inbound",),
        member_status="Clicked",
    ),
    "Content Syndication": ChannelProfile(
        budget_k=(30, 120),
        duration_days=(30, 120),
        acquisition_weight=2.5,
        nurture_weight=0.2,
        lift=0.01,
        enterprise_bias=0.05,
        lead_source="Content",
        campaign_types=("Inbound",),
        member_status="Responded",
    ),
    "Paid Search": ChannelProfile(
        budget_k=(50, 200),
        duration_days=(120, 365),
        acquisition_weight=2.0,
        nurture_weight=1.0,
        lift=0.05,
        enterprise_bias=0.0,
        lead_source="Website",
        campaign_types=("Inbound",),
        member_status="Clicked",
    ),
    "Organic Search": ChannelProfile(
        budget_k=(0, 8),
        duration_days=(240, 540),
        acquisition_weight=1.5,
        nurture_weight=0.8,
        lift=0.04,
        enterprise_bias=0.0,
        lead_source="Website",
        campaign_types=("Inbound",),
        member_status="Responded",
    ),
    "Webinar": ChannelProfile(
        budget_k=(8, 40),
        duration_days=(21, 60),
        acquisition_weight=0.8,
        nurture_weight=1.5,
        lift=0.09,
        enterprise_bias=0.05,
        lead_source="Webinar",
        campaign_types=("Inbound", "Nurture"),
        member_status="Registered",
        upgrades_to="Attended",
    ),
    "Email": ChannelProfile(
        budget_k=(2, 12),
        duration_days=(14, 60),
        acquisition_weight=0.1,
        nurture_weight=3.0,
        lift=0.025,
        enterprise_bias=0.0,
        lead_source="Website",
        campaign_types=("Nurture", "Outbound"),
        member_status="Opened",
        upgrades_to="Clicked",
    ),
    "Events": ChannelProfile(
        budget_k=(80, 300),
        duration_days=(7, 30),
        acquisition_weight=0.5,
        nurture_weight=1.0,
        lift=0.14,
        enterprise_bias=0.3,
        lead_source="Trade Show",
        campaign_types=("Field",),
        member_status="Registered",
        upgrades_to="Attended",
    ),
    "Referral": ChannelProfile(
        budget_k=(5, 25),
        duration_days=(180, 540),
        acquisition_weight=0.35,
        nurture_weight=0.0,
        lift=0.30,
        enterprise_bias=0.15,
        lead_source="Referral",
        campaign_types=("Partner",),
        member_status="Responded",
    ),
}

# Deal economics by company segment: median deal size (USD), planned sales
# cycle range (days), and base win rate before lead fit is applied.
SEGMENT_ECONOMICS: dict[str, tuple[float, tuple[int, int], float]] = {
    "SMB": (12_000.0, (14, 60), 0.32),
    "Mid-Market": (45_000.0, (30, 120), 0.27),
    "Enterprise": (180_000.0, (60, 240), 0.22),
}


TOUCH_EFFECT_MODES = ("independent", "cumulative", "persistent")
# Per-touch lift of every channel under lift_profile="uniform": close to the
# touch-weighted average of the channel profiles (about 0.049), so overall
# conversion stays comparable.
UNIFORM_LIFT = 0.05


@dataclass(frozen=True)
class GeneratorConfig:
    """All knobs of the synthetic CRM simulation.

    The defaults produce a realistic, moderately sized B2B dataset; the
    data-quality knobs (tracking loss, late arrival, duplicates, missing
    values) are on by default because real CRM extracts are never clean.
    Set them to 0 for a perfectly clean dataset.
    """

    seed: int = 42
    # Seed of the lead population (journeys, outcomes, CRM syncs); None =
    # ``seed``. Changing only lead_seed re-draws the prospects for the SAME
    # campaigns and budgets: the repeated-sampling experiment behind the
    # bootstrap coverage study (campaign_attribution.calibration).
    lead_seed: int | None = None
    n_campaigns: int = 30
    n_leads: int = 20_000
    as_of: date = AS_OF_DATE
    history_days: int = 540  # how far back campaigns may start

    # Journey shape: share of marketing leads whose journey is quick
    # (0-1 extra touches), standard (1-3) or long nurture (3-8).
    journey_mix: tuple[float, float, float] = (0.40, 0.42, 0.18)
    nurture_horizon_days: int = 120  # max gap between consecutive touches

    # Share of leads created by sales outbound with no campaign touch.
    outbound_lead_share: float = 0.10

    # Funnel mechanics. A touch advances a lead one stage with probability
    # lift * (0.5 + fit) * stage multiplier; "baseline" conversions happen
    # without marketing (sales follow-up), which rule-based attribution
    # will still credit to whatever touches preceded them.
    mql_multiplier: float = 3.0
    opportunity_multiplier: float = 1.0
    baseline_mql_rate: float = 0.05
    baseline_opportunity_rate: float = 0.12
    outbound_mql_rate: float = 0.25
    outbound_opportunity_rate: float = 0.35
    # How touches combine (a structural assumption, varied by the
    # sensitivity analysis to test whether conclusions are an artifact of it):
    #   "independent": each touch on its own may advance the lead, with the
    #       probability above; the touch that fires carries the causal effect,
    #       so causal credit concentrates on late touches.
    #   "cumulative": a stage's touches add up exposure (the same per-touch
    #       terms) and the lead advances once 1 - exp(-exposure) passes a
    #       per-lead threshold, so every earlier touch contributes; exposure
    #       starts again from zero after each milestone.
    #   "persistent": like cumulative, but exposure never resets: every
    #       touch, however early, keeps counting towards every later stage
    #       (lasting brand or awareness effects). Stage s is reached once
    #       1 - exp(-exposure * stage multiplier) passes its threshold.
    touch_effect_mode: str = "independent"
    # Controlled-experiment knobs (campaign_attribution.experiments). The
    # defaults leave the simulation exactly as described above.
    #   lift_profile "channel": per-touch lift from CHANNEL_PROFILES, where
    #       weak channels (Paid Social, Content Syndication) mostly ACQUIRE
    #       leads and strong ones (Events, Webinar) mostly NURTURE them, so
    #       channel strength is correlated with journey position.
    #   lift_profile "uniform": every channel gets UNIFORM_LIFT (campaigns
    #       still differ through their own random factor), which removes
    #       that correlation.
    lift_profile: str = "channel"
    # Multiplier on a touch's effect by its position in the lead's journey:
    # (first touch, touches in between, last touch). Position is fixed by
    # the full journey (when in the buying cycle the touch happens), so
    # removing a campaign in the counterfactual does not move the others.
    position_weights: tuple[float, float, float] = (1.0, 1.0, 1.0)
    # When a milestone a touch caused is recorded:
    #   "touch": shortly after that touch (MQL 0-7 days, opportunity 3-21
    #       days later): a demo request creates the opportunity. The touch
    #       that tips the lead over is then, by construction, the last touch
    #       before the opportunity, whatever its position in the journey.
    #   "journey_end": after the lead's nurture journey ends (sales follow-up
    #       on its own schedule): whether the lead converts still depends on
    #       its touches, but every touch precedes the opportunity, so the
    #       causal touch is no longer marked by being the last one.
    conversion_timing: str = "touch"
    # Interaction between channels: a touch is (1 + channel_synergy) times
    # as effective when the lead has already been reached through a
    # DIFFERENT channel. Removing that earlier touch removes the boost.
    channel_synergy: float = 0.0
    # Scales opportunity sales-cycle lengths (SEGMENT_ECONOMICS): 2.0 means
    # deals take twice as long to close, so less revenue is won by as_of.
    sales_cycle_multiplier: float = 1.0

    # --- data-quality imperfections ---------------------------------------
    tracking_loss_rate: float = 0.08  # non-first touches never recorded in the CRM
    late_arrival_rate: float = 0.06  # touches synced 7-45 days after they happen
    duplicate_delivery_rate: float = 0.03  # member rows re-delivered by the sync
    missing_lead_source_rate: float = 0.04  # leads with no lead_source
    dirty_channel_label_rate: float = 0.15  # campaigns with inconsistent channel text

    def __post_init__(self) -> None:
        if self.n_campaigns < len(CHANNEL_PROFILES):
            raise ValueError(
                f"n_campaigns must be >= {len(CHANNEL_PROFILES)} so every channel "
                f"has at least one campaign; got {self.n_campaigns}"
            )
        if self.n_leads < 1:
            raise ValueError(f"n_leads must be positive; got {self.n_leads}")
        if self.touch_effect_mode not in TOUCH_EFFECT_MODES:
            raise ValueError(
                f"touch_effect_mode must be one of {TOUCH_EFFECT_MODES}; "
                f"got {self.touch_effect_mode!r}"
            )
        if self.lift_profile not in ("channel", "uniform"):
            raise ValueError(
                f"lift_profile must be 'channel' or 'uniform'; got {self.lift_profile!r}"
            )
        if len(self.position_weights) != 3 or min(self.position_weights) < 0:
            raise ValueError(
                f"position_weights must be three non-negative numbers; got {self.position_weights}"
            )
        if self.conversion_timing not in ("touch", "journey_end"):
            raise ValueError(
                "conversion_timing must be 'touch' or 'journey_end'; "
                f"got {self.conversion_timing!r}"
            )
        if self.channel_synergy < 0:
            raise ValueError(f"channel_synergy must be >= 0; got {self.channel_synergy}")
        if self.sales_cycle_multiplier <= 0:
            raise ValueError(
                f"sales_cycle_multiplier must be positive; got {self.sales_cycle_multiplier}"
            )
        if abs(sum(self.journey_mix) - 1.0) > 1e-9:
            raise ValueError(f"journey_mix must sum to 1; got {self.journey_mix}")
        for name in (
            "outbound_lead_share",
            "tracking_loss_rate",
            "late_arrival_rate",
            "duplicate_delivery_rate",
            "missing_lead_source_rate",
            "dirty_channel_label_rate",
        ):
            value = getattr(self, name)
            if not 0.0 <= value < 1.0:
                raise ValueError(f"{name} must be in [0, 1); got {value}")
