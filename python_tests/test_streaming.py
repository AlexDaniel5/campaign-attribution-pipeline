"""Streamed generation (extract.stream_extract) must be indistinguishable
from the in-memory path (render_extract on simulate_world): same tables,
same rows, same order, same ground truth."""

from __future__ import annotations

from datetime import datetime, timedelta

import duckdb
import pytest

from campaign_attribution.extract import render_extract, stream_extract
from campaign_attribution.generator import simulate_world, simulation_tables
from campaign_attribution.loader import (
    RAW_SCHEMA,
    SIMULATION_DDL,
    SIMULATION_SCHEMA,
    TABLE_DDL,
    LandingWriter,
    create_schema,
    load_extract,
)
from campaign_attribution.profiles import GeneratorConfig

CFG = GeneratorConfig(
    n_leads=3000,
    n_campaigns=12,
    late_arrival_rate=0.2,
    duplicate_delivery_rate=0.1,
    tracking_loss_rate=0.2,
)


def _tables(con) -> dict[str, list[tuple]]:
    out = {}
    for t in TABLE_DDL:
        out[t] = con.execute(f"select * from {RAW_SCHEMA}.{t} order by all").fetchall()
    for t in SIMULATION_DDL:
        out[t] = con.execute(f"select * from {SIMULATION_SCHEMA}.{t} order by all").fetchall()
    return out


def test_streamed_extracts_equal_the_in_memory_ones(tmp_path):
    as_of = CFG.as_of
    dates = [(as_of - timedelta(days=5), None), (as_of, as_of - timedelta(days=5))]
    world = simulate_world(CFG)
    streamed, diagnostics = stream_extract(CFG, dates, tmp_path / "landing")
    assert diagnostics == world.diagnostics

    loaded = []
    for source in ("memory", "stream"):
        con = duckdb.connect()
        create_schema(con)
        for k, (d, since) in enumerate(dates):
            if source == "memory":
                data = render_extract(world, d, since)
                if d == as_of:
                    data.update(simulation_tables(world))
            else:
                data = streamed[k]
            load_extract(con, data, d, loaded_at=datetime(2026, 1, 1 + k), load_id=f"load{k}")
        loaded.append(_tables(con))
        con.close()
    memory, stream = loaded
    assert set(memory) == set(stream)
    for table in memory:
        assert memory[table] == stream[table], table
    assert all(memory[t] for t in ("raw_leads", "raw_campaign_members", "raw_opportunities"))


def test_streamed_simulation_refuses_dates_after_as_of(tmp_path):
    with pytest.raises(ValueError, match="after the simulation as_of"):
        stream_extract(CFG, [(CFG.as_of + timedelta(days=1), None)], tmp_path)


def test_landed_file_rows_are_validated_and_quarantined_as_delivered(tmp_path):
    con = duckdb.connect()
    create_schema(con)
    good = {
        "campaign_member_id": 1,
        "campaign_id": 2,
        "lead_id": 3,
        "member_status": "Sent",
        "touch_date": "2026-01-02",
        "created_date": "2026-01-02",
        "last_modified_date": "2026-01-02",
    }
    with LandingWriter(tmp_path / "m.csv", "raw_campaign_members") as w:
        for i in range(30):
            w.write({**good, "campaign_member_id": i})
        w.write({**good, "campaign_member_id": 99, "touch_date": "02/01/2026"})
    result = load_extract(con, {"raw_campaign_members": w.landed}, CFG.as_of)
    assert result.rows_loaded["raw_campaign_members"] == 30
    assert result.rows_rejected["raw_campaign_members"] == 1
    reason, record, row = con.execute(
        "select reason, record_json, _load_row from raw.raw_rejected_rows"
    ).fetchall()[0]
    assert reason == "touch_date: 02/01/2026 is not a valid DATE"
    assert '"touch_date": "02/01/2026"' in record and row == 30
