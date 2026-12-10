"""End to end on synthetic data: ingest -> dbt build -> quality report -> publish -> stream."""

from __future__ import annotations

import duckdb
import pytest

from vct_pipeline.ingest import run_ingest
from vct_pipeline.publish import publish_gold
from vct_pipeline.quality.checks import collect_dbt_results, run_bronze_checks
from vct_pipeline.quality.report import build_report, write_report
from vct_pipeline.streaming.consumer import run_consumer
from vct_pipeline.streaming.producer import run_producer
from vct_pipeline.transform import dbt_target_dir, run_dbt

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def built(synthetic_raw, tmp_path_factory):
    from vct_pipeline.config import PROJECT_ROOT, Settings

    lake = tmp_path_factory.mktemp("lake")
    settings = Settings(
        raw_dir=synthetic_raw,
        lake_dir=lake,
        contracts_path=PROJECT_ROOT / "config" / "contracts.yml",
        dbt_project_dir=PROJECT_ROOT / "dbt",
        reports_dir=lake / "reports",
        warehouse_path=lake / "warehouse" / "vct.duckdb",
    )
    results = run_ingest(settings)
    assert {r.status for r in results} == {"ingested"}
    assert run_dbt(settings, ["build"]), "dbt build failed; see output above"
    return settings


def _q(settings, sql: str) -> list[tuple]:
    con = duckdb.connect(str(settings.warehouse_path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_no_error_level_test_fails(built) -> None:
    checks = collect_dbt_results(dbt_target_dir(built))
    failures = [c for c in checks if c.status == "fail"]
    assert not failures, failures
    assert len(checks) > 100


def test_star_schema_is_populated(built) -> None:
    counts = dict(
        _q(
            built,
            """
        select 'games', count(*) from core.fct_games union all
        select 'matches', count(*) from core.fct_matches union all
        select 'player_games', count(*) from core.fct_player_games union all
        select 'team_rounds', count(*) from core.fct_team_rounds union all
        select 'compositions', count(*) from core.fct_team_compositions""",
        )
    )
    assert counts["games"] == 16
    assert counts["player_games"] == counts["games"] * 10
    assert counts["compositions"] == 8 * 2  # 2024 games x 2 teams (v2 schema only)


def test_name_correction_and_bo1_normalization(built) -> None:
    nrg = _q(built, "select distinct team_a_id from core.fct_matches where team_a_name = 'NRG'")
    assert nrg == [(1034,)]
    assert _q(built, "select count(*) from core.fct_matches where team_a_name = 'Mega Minors'") == [(0,)]
    # NRG's results stay on NRG's team ID, and the generic label check holds everywhere.
    assert _q(built, "select count(*) from core.fct_player_games where team_name = 'Mega Minors'") == [(0,)]
    assert _q(built, "select bool_and(is_team_label_consistent) from core.fct_matches") == [(True,)]
    bo1 = _q(
        built,
        "select team_a_maps_won, team_b_maps_won, series_score_unit "
        "from core.fct_matches where series_score_unit = 'rounds'",
    )
    assert bo1 == [(1, 0, "rounds")]


def test_side_inference_beats_the_reported_split(built) -> None:
    rows = dict(
        (r[0], r[1])
        for r in _q(
            built,
            """
        select check_name, agreement_rate from monitoring.mon_side_validation where season = 2024""",
        )
    )
    assert rows["inference_vs_ground_truth"] == 1.0
    assert rows["reported_split_vs_ground_truth"] < 0.75  # the fixture swaps half the games


def test_ambiguous_handle_is_not_resolved(built) -> None:
    statuses = dict(
        _q(
            built,
            """select player_id_status, count(*) from core.fct_player_games
                                 where season = 2022 group by 1""",
        )
    )
    assert statuses.get("ambiguous", 0) > 0


def test_reconciliation_with_source_aggregates(built) -> None:
    assert _q(built, "select min(is_match::int) from monitoring.mon_player_totals_reconciliation") == [(1,)]


def test_report_publish_and_stream(built) -> None:
    checks = run_bronze_checks(built) + collect_dbt_results(dbt_target_dir(built))
    report = build_report(checks)
    paths = write_report(report, built)
    assert paths["markdown"].read_text().startswith("# VCT pipeline data quality report")
    assert report["overall_status"] in ("pass", "warn")

    catalog = publish_gold(built, report["overall_status"])
    assert "core.fct_games" in catalog["tables"]
    assert (built.gold_dir / "analytics" / "mart_map_side_balance.parquet").exists()

    out = built.lake_dir / "events.jsonl"
    sent = run_producer(built, latest=2, speed=0, out=str(out))
    stats = run_consumer(built, source_file=str(out))
    assert stats["applied"] == sent and stats["games"] == 2
    assert (built.streaming_dir / "live_games.parquet").exists()
