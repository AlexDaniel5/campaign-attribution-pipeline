"""Render the CRM state of a simulated world on an extract date.

A real pipeline does not see the world; it sees periodic CRM extracts.
``render_extract(world, D)`` returns what the CRM showed on date D:

  * campaigns, leads, contacts and opportunities as full-state tables
    (the state on D: current stage, current amount, current forecast
    close date, current budget), each with a ``last_modified_date``;
  * campaign_members as an append-only change feed: every row version
    whose delivery date falls in (since, D]. Versions include late
    arrivals, status updates and duplicate re-deliveries, which is
    exactly what the incremental touch model must deduplicate.

Rendering is a pure function of (world, D, since), so a sequence of
extracts and a single extract on the final date describe the same world.

``stream_extract`` renders the same rows lead by lead straight into
landing files (campaign_attribution.loader.LandingWriter) while the
simulation runs, for one or several extract dates in a single pass, so a
large world never has to be held in memory: neither its objects nor its
row dicts. It produces the same tables, row for row and in the same order,
as render_extract on simulate_world (python_tests/test_streaming.py).
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from campaign_attribution.generator import (
    Campaign,
    Lead,
    MemberVersion,
    Opportunity,
    Simulation,
    World,
)
from campaign_attribution.loader import LandedFile, LandingWriter
from campaign_attribution.profiles import OPEN_STAGES, GeneratorConfig


def _campaign_rows(campaigns: list[Campaign], d: date) -> list[dict[str, Any]]:
    rows = []
    for c in campaigns:
        if c.created_date > d:
            continue
        revised = c.budget_revised_date is not None and c.budget_revised_date <= d
        changes = [c.created_date]
        if c.start_date <= d:
            changes.append(c.start_date)  # activated
        if c.end_date < d:
            changes.append(c.end_date + timedelta(days=1))  # deactivated
        if revised:
            changes.append(c.budget_revised_date)
        rows.append(
            {
                "campaign_id": c.campaign_id,
                "campaign_name": c.campaign_name,
                "channel": c.channel_label,
                "campaign_type": c.campaign_type,
                "start_date": c.start_date,
                "end_date": c.end_date,
                "budget_usd": c.revised_budget_usd if revised else c.budget_usd,
                "is_active": c.start_date <= d <= c.end_date,
                "last_modified_date": max(changes),
            }
        )
    return rows


def opportunity_state(opp: Opportunity, d: date) -> dict[str, Any]:
    """Stage, amount, close date and last change date of ``opp`` on ``d``."""
    total_days = max((opp.actual_close_date - opp.created_date).days, 1)
    revised = opp.amount_revised_date is not None and opp.amount_revised_date <= d
    changes = [opp.created_date]
    if revised:
        changes.append(opp.amount_revised_date)

    if opp.actual_close_date <= d:
        stage = "Closed Won" if opp.is_won_at_close else "Closed Lost"
        close_date = opp.actual_close_date
        changes.append(opp.actual_close_date)
        stage_index = len(OPEN_STAGES)
    else:
        progress = (d - opp.created_date).days / total_days
        stage_index = min(int(progress * len(OPEN_STAGES)), len(OPEN_STAGES) - 1)
        stage = OPEN_STAGES[stage_index]
        if opp.planned_close_date > d:
            close_date = opp.planned_close_date
        else:
            # The rep pushes the forecast by slip_days each time it passes.
            pushes = (d - opp.planned_close_date).days // opp.slip_days + 1
            close_date = opp.planned_close_date + timedelta(days=pushes * opp.slip_days)
            changes.append(close_date - timedelta(days=opp.slip_days))
    for j in range(1, min(stage_index, len(OPEN_STAGES) - 1) + 1):
        changes.append(
            opp.created_date + timedelta(days=math.ceil(j * total_days / len(OPEN_STAGES)))
        )

    return {
        "stage": stage,
        "amount_usd": opp.revised_amount_usd if revised else opp.amount_usd,
        "close_date": close_date,
        "is_closed": opp.actual_close_date <= d,
        "is_won": opp.actual_close_date <= d and opp.is_won_at_close,
        "last_modified_date": max(c for c in changes if c <= d),
    }


def _lead_row(lead: Lead, d: date) -> dict[str, Any] | None:
    if lead.created_date > d:
        return None
    is_mql = lead.mql_date is not None and lead.mql_date <= d
    opp = lead.opportunity
    converted = opp is not None and opp.created_date <= d
    status = "Converted" if converted else "MQL" if is_mql else lead.unqualified_status
    return {
        "lead_id": lead.lead_id,
        "first_name": lead.first_name,
        "last_name": lead.last_name,
        "email": lead.email,
        "company": lead.company,
        "title": lead.title,
        "lead_source": lead.lead_source,
        "company_segment": lead.company_segment,
        "created_date": lead.created_date,
        "lead_status": status,
        "is_mql": is_mql,
        "mql_date": lead.mql_date if is_mql else None,
        "is_converted": converted,
        "converted_date": opp.created_date if converted else None,
        "converted_contact_id": lead.contact_id if converted else None,
    }


def _contact_and_opportunity(lead: Lead, d: date) -> tuple[dict, dict] | None:
    opp = lead.opportunity
    if opp is None or opp.created_date > d:
        return None
    contact = {
        "contact_id": lead.contact_id,
        "lead_id": lead.lead_id,
        "first_name": lead.first_name,
        "last_name": lead.last_name,
        "email": lead.email,
        "company": lead.company,
        "title": lead.title,
        "created_date": opp.created_date,
    }
    opportunity = {
        "opportunity_id": opp.opportunity_id,
        "contact_id": lead.contact_id,
        "opportunity_name": f"{lead.company} - New Business #{opp.opportunity_id}",
        "created_date": opp.created_date,
        **opportunity_state(opp, d),
    }
    return contact, opportunity


def _member_row(v: MemberVersion) -> dict[str, Any]:
    return {
        "campaign_member_id": v.campaign_member_id,
        "campaign_id": v.campaign_id,
        "lead_id": v.lead_id,
        "member_status": v.member_status,
        "touch_date": v.touch_date,
        "created_date": v.created_date,
        "last_modified_date": v.last_modified_date,
    }


def _delivered(v: MemberVersion, d: date, since: date | None) -> bool:
    return v.available_date <= d and (since is None or v.available_date > since)


def render_extract(world: World, d: date, since: date | None = None) -> dict[str, list[dict]]:
    """CRM extract on date ``d``. Members delivered on or before ``since``
    are omitted (they were in an earlier extract)."""
    if d > world.config.as_of:
        raise ValueError(f"extract date {d} is after the simulation as_of {world.config.as_of}")
    contacts, opportunities, leads = [], [], []
    for lead in world.leads:
        if (row := _lead_row(lead, d)) is not None:
            leads.append(row)
        if (pair := _contact_and_opportunity(lead, d)) is not None:
            contacts.append(pair[0])
            opportunities.append(pair[1])
    return {
        "raw_campaigns": _campaign_rows(world.campaigns, d),
        "raw_leads": leads,
        "raw_contacts": contacts,
        "raw_campaign_members": [
            _member_row(v) for v in world.member_versions if _delivered(v, d, since)
        ],
        "raw_opportunities": opportunities,
    }


def stream_extract(
    cfg: GeneratorConfig,
    extracts: Sequence[tuple[date, date | None]],
    directory: Path,
) -> tuple[list[dict[str, list[dict[str, Any]] | LandedFile]], dict[str, float]]:
    """Simulate ``cfg`` and write the extracts ``(d, since)`` as landing files.

    One pass over the simulation; nothing is kept per lead. Returns, per
    extract, the table -> LandedFile mapping ``load_extract`` accepts (raw
    campaigns as a list: there are few), with the simulation's ground-truth
    tables added to the extract dated ``cfg.as_of``; and the simulation's
    position diagnostics. Equivalent to render_extract(simulate_world(cfg), d,
    since) for every extract.
    """
    for d, _ in extracts:
        if d > cfg.as_of:
            raise ValueError(f"extract date {d} is after the simulation as_of {cfg.as_of}")
    sim = Simulation(cfg)
    directory.mkdir(parents=True, exist_ok=True)
    tables = ("raw_leads", "raw_contacts", "raw_campaign_members", "raw_opportunities")
    writers = [
        {t: LandingWriter(directory / f"{k}_{t}.csv", t) for t in tables}
        for k in range(len(extracts))
    ]
    try:
        for lead, versions in sim.leads():
            for (d, since), w in zip(extracts, writers, strict=True):
                if (row := _lead_row(lead, d)) is not None:
                    w["raw_leads"].write(row)
                if (pair := _contact_and_opportunity(lead, d)) is not None:
                    w["raw_contacts"].write(pair[0])
                    w["raw_opportunities"].write(pair[1])
                for v in versions:
                    if _delivered(v, d, since):
                        w["raw_campaign_members"].write(_member_row(v))
    finally:
        for w in writers:
            for writer in w.values():
                writer.close()
    out: list[dict[str, list[dict[str, Any]] | LandedFile]] = []
    for (d, _), w in zip(extracts, writers, strict=True):
        data: dict[str, list[dict[str, Any]] | LandedFile] = {
            "raw_campaigns": _campaign_rows(sim.campaigns, d),
            "raw_leads": w["raw_leads"].landed,
            "raw_contacts": w["raw_contacts"].landed,
            "raw_campaign_members": w["raw_campaign_members"].landed,
            "raw_opportunities": w["raw_opportunities"].landed,
        }
        if d == cfg.as_of:
            data["sim_campaign_ground_truth"] = sim.ground_truth()
            data["sim_opportunity_truth"] = sim.opportunity_truth
        out.append(data)
    return out, dict(sim.diagnostics)
