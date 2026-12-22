"""pytest suite for the CRM simulation, extract renderer and DuckDB loader.

Validates schema shape, referential integrity, determinism, the
snapshot-timeline invariants, the controlled data-quality imperfections,
the ground-truth construction, and that YAML configuration stays in sync
with the generator. Runs against in-memory DuckDB on a reduced world so
it is fast and needs no on-disk warehouse.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest
import yaml

from campaign_attribution.extract import opportunity_state, render_extract
from campaign_attribution.generator import generate_all, simulate_world, simulation_tables
from campaign_attribution.loader import (
    RAW_SCHEMA,
    REJECTED_TABLE,
    SIMULATION_SCHEMA,
    TABLE_DDL,
    RejectThresholdError,
    SchemaDriftError,
    load_extract,
    load_warehouse,
)
from campaign_attribution.profiles import (
    AS_OF_DATE,
    CATEGORIES,
    CHANNEL_PROFILES,
    OPEN_STAGES,
    GeneratorConfig,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_STATE_PKS = {
    "raw_campaigns": "campaign_id",
    "raw_leads": "lead_id",
    "raw_contacts": "contact_id",
    "raw_opportunities": "opportunity_id",
}


@pytest.fixture(scope="module")
def world():
    return simulate_world(GeneratorConfig(n_leads=4000, n_campaigns=16))


@pytest.fixture(scope="module")
def data(world):
    tables = render_extract(world, world.config.as_of)
    tables.update(simulation_tables(world))
    return tables


@pytest.fixture(scope="module")
def con(data):
    connection = duckdb.connect(":memory:")
    load_warehouse(connection, data)
    yield connection
    connection.close()


def _scalar(con, sql, params=None):
    return con.execute(sql, params or []).fetchall()[0][0]


# --- schema shape and loading ---------------------------------------------


def test_all_tables_created_with_load_metadata(con):
    for table in TABLE_DDL:
        cols = {
            r[0]
            for r in con.execute(
                "select column_name from information_schema.columns "
                "where table_schema = ? and table_name = ?",
                [RAW_SCHEMA, table],
            ).fetchall()
        }
        assert {"_extract_date", "_loaded_at"} <= cols, table
    assert _scalar(con, f"select count(*) from {SIMULATION_SCHEMA}.sim_campaign_ground_truth") > 0


def test_row_counts_match_generated(con, data):
    for table, rows in data.items():
        schema = SIMULATION_SCHEMA if table.startswith("sim_") else RAW_SCHEMA
        assert _scalar(con, f"select count(*) from {schema}.{table}") == len(rows), table


def test_values_round_trip_through_csv_landing(con, data):
    """NULLs, booleans and dates survive the CSV + COPY bulk load."""
    lead = next(r for r in data["raw_leads"] if r["lead_source"] is None)
    row = con.execute(
        f"select lead_source, is_mql, created_date from {RAW_SCHEMA}.raw_leads where lead_id = ?",
        [lead["lead_id"]],
    ).fetchall()[0]
    assert row == (None, lead["is_mql"], lead["created_date"])


def test_full_state_primary_keys_unique(con):
    for table, pk in FULL_STATE_PKS.items():
        total, distinct = con.execute(
            f"select count({pk}), count(distinct {pk}) from {RAW_SCHEMA}.{table}"
        ).fetchall()[0]
        assert total == distinct, f"{table}.{pk} is not unique"


def test_load_extract_replaces_full_state_and_appends_member_feed(world):
    con = duckdb.connect(":memory:")
    first, second = world.config.as_of - timedelta(days=30), world.config.as_of
    load_extract(con, render_extract(world, first), first)
    n_members_first = _scalar(con, "select count(*) from raw.raw_campaign_members")
    batch = render_extract(world, second, since=first)
    load_extract(con, batch, second)
    assert _scalar(con, "select count(*) from raw.raw_campaign_members") == n_members_first + len(
        batch["raw_campaign_members"]
    )
    assert _scalar(con, "select count(*) from raw.raw_leads") == len(batch["raw_leads"])
    assert _scalar(con, "select count(distinct _extract_date) from raw.raw_leads") == 1
    con.close()


def test_failed_load_rolls_back(world):
    con = duckdb.connect(":memory:")
    good = render_extract(world, world.config.as_of)
    load_extract(con, good, world.config.as_of)
    bad = {**good, "raw_unknown_table": []}
    with pytest.raises(KeyError):
        load_extract(con, bad, world.config.as_of)
    assert _scalar(con, "select count(*) from raw.raw_leads") == len(good["raw_leads"])
    con.close()


def test_schema_drift_fails_the_load_with_a_rename_hint(world):
    con = duckdb.connect(":memory:")
    good = render_extract(world, world.config.as_of)
    load_extract(con, good, world.config.as_of)
    renamed = [
        {("budget" if k == "budget_usd" else k): v for k, v in r.items()}
        for r in good["raw_campaigns"]
    ]
    with pytest.raises(SchemaDriftError, match=r"budget_usd.*may be renames"):
        load_extract(con, {**good, "raw_campaigns": renamed}, world.config.as_of)
    # Nothing was written: the earlier state is intact.
    assert _scalar(con, "select count(*) from raw.raw_campaigns") == len(good["raw_campaigns"])
    con.close()


def test_new_upstream_columns_are_ignored_and_reported(world):
    con = duckdb.connect(":memory:")
    data = render_extract(world, world.config.as_of)
    data["raw_leads"] = [{**r, "utm_source": "x"} for r in data["raw_leads"]]
    result = load_extract(con, data, world.config.as_of)
    assert result.ignored_columns == {"raw_leads": ["utm_source"]}
    assert result.rows_loaded["raw_leads"] == len(data["raw_leads"])
    con.close()


def test_invalid_rows_are_quarantined_not_loaded(world):
    con = duckdb.connect(":memory:")
    data = render_extract(world, world.config.as_of)
    leads = [dict(r) for r in data["raw_leads"]]
    leads[0]["lead_id"] = None
    leads[1]["created_date"] = "not a date"
    result = load_extract(con, {**data, "raw_leads": leads}, world.config.as_of)
    assert result.rows_rejected["raw_leads"] == 2
    assert _scalar(con, "select count(*) from raw.raw_leads") == len(leads) - 2
    reasons = con.execute(
        f"select reason from raw.{REJECTED_TABLE} where table_name = 'raw_leads'"
    ).fetchall()
    assert len(reasons) == 2
    con.close()


def test_mostly_invalid_file_is_refused(world):
    con = duckdb.connect(":memory:")
    data = render_extract(world, world.config.as_of)
    leads = [{**r, "created_date": "garbage"} for r in data["raw_leads"]]
    with pytest.raises(RejectThresholdError, match="malformed"):
        load_extract(con, {**data, "raw_leads": leads}, world.config.as_of)
    assert _scalar(con, f"select count(*) from raw.{REJECTED_TABLE}") == 0
    con.close()


def test_stale_full_state_redelivery_keeps_the_newer_state(world):
    con = duckdb.connect(":memory:")
    old, new = world.config.as_of - timedelta(days=30), world.config.as_of
    load_extract(con, render_extract(world, new), new)
    leads_before = con.execute("select * from raw.raw_leads order by lead_id").fetchall()
    result = load_extract(con, render_extract(world, old), old)
    assert "raw_leads" in result.stale_tables_skipped
    assert con.execute("select * from raw.raw_leads order by lead_id").fetchall() == leads_before
    con.close()


# --- referential integrity ------------------------------------------------


@pytest.mark.parametrize(
    ("child", "fk", "parent", "pk"),
    [
        ("raw_contacts", "lead_id", "raw_leads", "lead_id"),
        ("raw_campaign_members", "campaign_id", "raw_campaigns", "campaign_id"),
        ("raw_campaign_members", "lead_id", "raw_leads", "lead_id"),
        ("raw_opportunities", "contact_id", "raw_contacts", "contact_id"),
    ],
)
def test_foreign_keys_resolve(con, child, fk, parent, pk):
    orphans = _scalar(
        con,
        f"select count(*) from {RAW_SCHEMA}.{child} c "
        f"left join {RAW_SCHEMA}.{parent} p on c.{fk} = p.{pk} where p.{pk} is null",
    )
    assert orphans == 0


def test_categorical_values_within_vocabulary(con):
    checks = {
        ("raw_campaigns", "campaign_type"): CATEGORIES["campaign_type"],
        ("raw_leads", "lead_source"): CATEGORIES["lead_source"],
        ("raw_leads", "lead_status"): CATEGORIES["lead_status"],
        ("raw_leads", "company_segment"): CATEGORIES["company_segment"],
        ("raw_campaign_members", "member_status"): CATEGORIES["member_status"],
        ("raw_opportunities", "stage"): CATEGORIES["opportunity_stage"],
    }
    for (table, col), allowed in checks.items():
        values = {
            r[0]
            for r in con.execute(
                f"select distinct {col} from {RAW_SCHEMA}.{table} where {col} is not null"
            ).fetchall()
        }
        assert values <= set(allowed), f"{table}.{col} has {values - set(allowed)}"


def test_channel_labels_normalize_to_known_channels(con):
    """Dirty labels must still map to a canonical channel after the same
    normalization stg_campaigns applies."""
    keys = {
        r[0]
        for r in con.execute(
            "select distinct lower(regexp_replace(trim(channel), '\\s+', ' ', 'g')) "
            f"from {RAW_SCHEMA}.raw_campaigns"
        ).fetchall()
    }
    assert keys <= {c.lower() for c in CATEGORIES["channel"]}


# --- determinism ------------------------------------------------------------


def test_deterministic_with_seed():
    assert generate_all(seed=7, n_leads=300, n_campaigns=8) == generate_all(
        seed=7, n_leads=300, n_campaigns=8
    )


def test_adding_leads_does_not_change_existing_leads():
    """Per-lead RNGs: generating more leads leaves earlier leads identical."""
    small = generate_all(seed=11, n_leads=200, n_campaigns=8)
    large = generate_all(seed=11, n_leads=400, n_campaigns=8)
    assert small["raw_campaigns"] == large["raw_campaigns"]
    assert small["raw_leads"] == large["raw_leads"][:200]


def test_seed_changes_the_world():
    assert generate_all(seed=1, n_leads=200, n_campaigns=8) != generate_all(
        seed=2, n_leads=200, n_campaigns=8
    )


# --- snapshot timeline ------------------------------------------------------


@pytest.mark.parametrize("as_of", [AS_OF_DATE, date(2024, 3, 15)])
def test_no_event_after_snapshot(as_of):
    data = generate_all(seed=3, n_leads=600, n_campaigns=10, as_of=as_of)
    dates = [m["touch_date"] for m in data["raw_campaign_members"]]
    dates += [m["last_modified_date"] for m in data["raw_campaign_members"]]
    for lead in data["raw_leads"]:
        dates += [lead["created_date"], lead["mql_date"], lead["converted_date"]]
    for o in data["raw_opportunities"]:
        dates += [o["created_date"], o["last_modified_date"]]
        if o["is_closed"]:
            dates.append(o["close_date"])
    assert max(d for d in dates if d is not None) <= as_of


def test_touches_fall_inside_campaign_window(world):
    windows = {c.campaign_id: (c.start_date, c.end_date) for c in world.campaigns}
    for lead in world.leads:
        for t in lead.touches:
            start, end = windows[t.campaign_id]
            assert start <= t.touch_date <= end


def test_lead_milestones_are_chronological(world):
    for lead in world.leads:
        if lead.touches:
            assert lead.created_date == lead.touches[0].touch_date
            assert lead.touches == sorted(lead.touches, key=lambda t: t.touch_date)
            assert len({t.campaign_id for t in lead.touches}) == len(lead.touches)
        if lead.mql_date is not None:
            assert lead.mql_date >= lead.created_date
        if lead.opportunity is not None:
            assert lead.mql_date is not None
            assert lead.opportunity.created_date > lead.mql_date
            if lead.touches:
                assert lead.touches[0].touch_date < lead.opportunity.created_date


def test_opportunity_status_matches_snapshot(data):
    for o in data["raw_opportunities"]:
        assert o["close_date"] > o["created_date"]
        assert o["last_modified_date"] <= AS_OF_DATE
        if o["is_closed"]:
            assert o["close_date"] <= AS_OF_DATE
            assert o["stage"] == ("Closed Won" if o["is_won"] else "Closed Lost")
        else:
            assert o["close_date"] > AS_OF_DATE  # forecast is in the future
            assert o["stage"] in OPEN_STAGES
            assert not o["is_won"]


def test_opportunity_state_progresses_monotonically(world):
    """Over successive extract dates an open deal only moves forward:
    stage order never decreases and the forecast close never moves earlier."""
    order = {s: i for i, s in enumerate(CATEGORIES["opportunity_stage"])}
    for lead in world.leads:
        opp = lead.opportunity
        if opp is None:
            continue
        previous = None
        d = opp.created_date
        while d <= world.config.as_of:
            state = opportunity_state(opp, d)
            if previous and not previous["is_closed"]:
                assert order[state["stage"]] >= order[previous["stage"]]
                if not state["is_closed"]:
                    assert state["close_date"] >= previous["close_date"]
                assert state["last_modified_date"] >= previous["last_modified_date"]
            previous = state
            d += timedelta(days=11)


def test_extract_sequence_equals_single_extract(world):
    """Member batches over several extracts add up to the single final
    extract, and full-state tables on the final date are identical."""
    final = world.config.as_of
    dates = [final - timedelta(days=60), final - timedelta(days=30), final]
    batches, since = [], None
    for d in dates:
        batches.append(render_extract(world, d, since=since))
        since = d
    single = render_extract(world, final)

    def as_key(row):
        return tuple(sorted(row.items()))

    combined = Counter(as_key(r) for b in batches for r in b["raw_campaign_members"])
    assert combined == Counter(as_key(r) for r in single["raw_campaign_members"])
    for table in FULL_STATE_PKS:
        assert batches[-1][table] == single[table]


def test_extract_after_snapshot_is_rejected(world):
    with pytest.raises(ValueError, match="after the simulation as_of"):
        render_extract(world, world.config.as_of + timedelta(days=1))


# --- imperfections ------------------------------------------------------------


def test_default_dataset_contains_controlled_imperfections(world, data):
    touches = [t for lead in world.leads for t in lead.touches]
    lost = sum(not t.recorded for t in touches) / sum(
        len(lead.touches) - 1 for lead in world.leads if lead.touches
    )
    assert 0.05 < lost < 0.11  # tracking_loss_rate 0.08 on non-first touches
    ids = Counter(m["campaign_member_id"] for m in data["raw_campaign_members"])
    assert any(n > 1 for n in ids.values())  # updates / duplicate deliveries
    assert any(
        m["created_date"] > m["touch_date"] + timedelta(days=6)
        for m in data["raw_campaign_members"]
    )  # late syncs
    assert any(lead["lead_source"] is None for lead in data["raw_leads"])
    assert any(c["channel"] not in CHANNEL_PROFILES for c in data["raw_campaigns"])


def test_clean_mode_has_no_imperfections():
    cfg = GeneratorConfig(
        n_leads=1500,
        n_campaigns=10,
        tracking_loss_rate=0,
        late_arrival_rate=0,
        duplicate_delivery_rate=0,
        missing_lead_source_rate=0,
        dirty_channel_label_rate=0,
    )
    world = simulate_world(cfg)
    data = render_extract(world, cfg.as_of)
    assert all(t.recorded for lead in world.leads for t in lead.touches)
    assert all(
        m["created_date"] <= m["touch_date"] + timedelta(days=2)
        for m in data["raw_campaign_members"]
    )
    assert all(c["channel"] in CHANNEL_PROFILES for c in data["raw_campaigns"])
    assert all(lead["lead_source"] is not None for lead in data["raw_leads"])


def test_dataset_has_every_opportunity_outcome_and_unattributable_deals(world, data):
    outcomes = {
        ("won" if o["is_won"] else "lost") if o["is_closed"] else "open"
        for o in data["raw_opportunities"]
    }
    assert outcomes == {"open", "won", "lost"}
    # Sales-sourced (outbound) leads have no touches; some still convert.
    assert any(lead.opportunity and not lead.touches for lead in world.leads)


def test_channels_have_distinct_economics(world):
    """High-volume channels convert worse than low-volume, high-intent ones."""
    by_channel: dict[str, list[int]] = {}
    channel = {c.campaign_id: c.channel for c in world.campaigns}
    for lead in world.leads:
        if lead.touches:
            stats = by_channel.setdefault(channel[lead.touches[0].campaign_id], [0, 0])
            stats[0] += 1
            stats[1] += lead.opportunity is not None
    rate = {ch: opps / leads for ch, (leads, opps) in by_channel.items()}
    assert by_channel["Paid Social"][0] > by_channel["Referral"][0]
    assert rate["Referral"] > rate["Paid Social"]


def test_config_validation():
    with pytest.raises(ValueError, match="n_campaigns"):
        GeneratorConfig(n_campaigns=5)
    with pytest.raises(ValueError, match="tracking_loss_rate"):
        GeneratorConfig(tracking_loss_rate=1.5)
    with pytest.raises(ValueError, match="touch_effect_mode"):
        GeneratorConfig(touch_effect_mode="additive")
    with pytest.raises(ValueError, match="sales_cycle_multiplier"):
        GeneratorConfig(sales_cycle_multiplier=0)


def _tables(cfg: GeneratorConfig) -> dict:
    world = simulate_world(cfg)
    return {**render_extract(world, cfg.as_of), **simulation_tables(world)}


def test_new_knobs_default_to_the_unchanged_world():
    base = GeneratorConfig(n_leads=1500, n_campaigns=12)
    explicit = GeneratorConfig(
        n_leads=1500, n_campaigns=12, touch_effect_mode="independent", sales_cycle_multiplier=1.0
    )
    assert _tables(base) == _tables(explicit)
    # Guard against comparing two identical-but-wrong worlds.
    assert len(_tables(base)["raw_leads"]) == 1500
    assert _tables(base) != _tables(GeneratorConfig(n_leads=1500, n_campaigns=12, seed=7))


def test_generate_all_refuses_a_config_as_seed():
    with pytest.raises(TypeError, match="seed must be an int"):
        generate_all(GeneratorConfig(n_leads=100))


def test_cumulative_touch_effects_keep_ground_truth_monotone():
    world = simulate_world(
        GeneratorConfig(n_leads=3000, n_campaigns=16, touch_effect_mode="cumulative")
    )
    assert any(lead.opportunity for lead in world.leads)
    for metric in ("opportunities", "pipeline_usd", "won_revenue_usd"):
        assert all(r[f"true_incremental_{metric}"] >= 0 for r in world.ground_truth), metric


def test_longer_sales_cycles_delay_closes():
    def mean_cycle(mult):
        world = simulate_world(
            GeneratorConfig(n_leads=3000, n_campaigns=16, sales_cycle_multiplier=mult)
        )
        opps = [lead.opportunity for lead in world.leads if lead.opportunity]
        return sum((o.planned_close_date - o.created_date).days for o in opps) / len(opps)

    assert mean_cycle(2.0) > 1.5 * mean_cycle(1.0)


# --- ground truth -------------------------------------------------------------


def test_ground_truth_is_monotone_and_complete(world):
    """Removing a campaign can only lose opportunities, pipeline and won
    revenue (per-stage draws and journey-anchored lags make outcomes and
    milestone dates monotone in the touch set), and every campaign has a row."""
    assert {r["campaign_id"] for r in world.ground_truth} == {
        c.campaign_id for c in world.campaigns
    }
    for metric in ("opportunities", "pipeline_usd", "won_revenue_usd"):
        assert all(r[f"true_incremental_{metric}"] >= 0 for r in world.ground_truth), metric
    touched = Counter(t.campaign_id for lead in world.leads for t in lead.touches)
    for r in world.ground_truth:
        assert r["touched_leads"] == touched[r["campaign_id"]]


def test_untouched_campaign_has_no_incremental_effect():
    world = simulate_world(GeneratorConfig(n_leads=50, n_campaigns=40))
    untouched = {c.campaign_id for c in world.campaigns} - {
        t.campaign_id for lead in world.leads for t in lead.touches
    }
    assert untouched
    for r in world.ground_truth:
        if r["campaign_id"] in untouched:
            assert r["true_incremental_pipeline_usd"] == 0


# --- configuration kept in sync with dbt ------------------------------------


def test_as_of_date_matches_dbt_var():
    project = yaml.safe_load((REPO_ROOT / "dbt_project.yml").read_text())
    assert date.fromisoformat(project["vars"]["as_of_date"]) == AS_OF_DATE


def test_channel_mapping_seed_covers_every_channel():
    lines = (REPO_ROOT / "seeds" / "channel_mapping.csv").read_text().splitlines()[1:]
    mapped = {line.split(",")[1] for line in lines}
    assert mapped == set(CATEGORIES["channel"])


def test_accepted_values_match_vocabulary():
    """CATEGORIES is the source of truth for the dbt accepted_values tests."""
    staging = yaml.safe_load((REPO_ROOT / "models" / "staging" / "_staging.yml").read_text())
    column_to_category = {
        ("stg_campaigns", "channel"): "channel",
        ("stg_campaigns", "campaign_type"): "campaign_type",
        ("stg_leads", "lead_status"): "lead_status",
        ("stg_leads", "lead_source"): "lead_source",
        ("stg_leads", "company_segment"): "company_segment",
        ("stg_campaign_members", "member_status"): "member_status",
        ("stg_opportunities", "stage"): "opportunity_stage",
    }
    found = {}
    for model in staging["models"]:
        for col in model.get("columns", []):
            for test in col.get("data_tests", []):
                if isinstance(test, dict) and "accepted_values" in test:
                    found[(model["name"], col["name"])] = test["accepted_values"]["arguments"][
                        "values"
                    ]
    assert set(found) == set(column_to_category)
    for key, category in column_to_category.items():
        assert sorted(found[key]) == sorted(CATEGORIES[category]), key
