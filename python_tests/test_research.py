"""The research studies end to end on small worlds: controlled experiments
(campaign_attribution.experiments) and bootstrap coverage
(campaign_attribution.calibration). Each world goes through the real
generator, loader and dbt build. Marked ``integration``."""

from __future__ import annotations

import duckdb
import pytest

from campaign_attribution import calibration, experiments
from campaign_attribution.report import MODEL_LABELS  # not dashboard_data: no pandas here

pytestmark = pytest.mark.integration


def _rows(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_the_best_model_follows_the_simulated_mechanism(tmp_path):
    """If the evaluation measured model shapes rather than the mechanism, the
    same model would win both experiments."""
    db = tmp_path / "research.duckdb"
    experiments.main(
        ["--db", str(db), "--seeds", "2", "--leads", "4000", "--jobs", "2",
         "--only", "early_touches", "late_touches", "--workdir", str(tmp_path)]
    )  # fmt: skip
    best = dict(
        _rows(
            db,
            "select experiment, arg_min(attribution_model, mean_error) "
            "from analysis.experiment_summary "
            "where metric = 'journey_split' and truth_basis = 'shapley' group by 1",
        )
    )
    assert best == {"early_touches": "first_touch", "late_touches": "last_touch"}
    # The reference row is never counted as a winner.
    assert _rows(
        db,
        "select coalesce(sum(times_most_accurate), 0) from analysis.experiment_summary "
        "where attribution_model = 'baseline_budget_share'",
    ) == [(0,)]
    # True credit by journey position covers the whole truth in each world.
    for _, total in _rows(
        db,
        "select experiment, sum(share_of_true_pipeline) from analysis.experiment_positions "
        "where estimand = 'shapley' group by 1",
    ):
        assert total == pytest.approx(1.0)


def test_calibration_reports_coverage_for_every_model(tmp_path):
    db = tmp_path / "calibration.duckdb"
    calibration.main(
        ["--db", str(db), "--worlds", "3", "--replicates", "20", "--leads", "3000",
         "--jobs", "2", "--workdir", str(tmp_path)]
    )  # fmt: skip
    coverage = _rows(
        db, "select attribution_model, quantity, coverage, intervals "
        "from analysis.calibration_coverage where credited_deals = 'all'"
    )  # fmt: skip
    assert {m for m, *_ in coverage} == set(MODEL_LABELS)
    assert {q for _, q, *_ in coverage} >= {"share", "rank", "roi", "true_share_shapley"}
    assert all(0 <= c <= 1 and n > 0 for *_, c, n in coverage)
    budget = _rows(db, "select attribution_model, worlds, mean_interval_width "
                   "from analysis.calibration_error_budget")  # fmt: skip
    assert {m for m, *_ in budget} == set(MODEL_LABELS)
    assert all(w == 3 and width > 0 for _, w, width in budget)
