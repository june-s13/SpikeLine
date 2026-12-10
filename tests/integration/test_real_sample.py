"""End to end on the committed real-data sample (data/sample: Champions 2022 and 2026).

Unlike the synthetic fixtures, these are real vlr.gg rows, including NRG's 2026 series
written as 'Mega Minors' and the swapped attack/defense split.
"""

from __future__ import annotations

import duckdb
import pytest

from vct_pipeline.config import PROJECT_ROOT, Settings
from vct_pipeline.ingest import run_ingest
from vct_pipeline.quality.checks import collect_dbt_results
from vct_pipeline.transform import dbt_target_dir, run_dbt

pytestmark = pytest.mark.integration
SAMPLE = PROJECT_ROOT / "data" / "sample"


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    if not (SAMPLE / "vct_2026").exists():
        pytest.skip("data/sample not present")
    lake = tmp_path_factory.mktemp("real_lake")
    settings = Settings(
        raw_dir=SAMPLE,
        lake_dir=lake,
        contracts_path=PROJECT_ROOT / "config" / "contracts.yml",
        dbt_project_dir=PROJECT_ROOT / "dbt",
        reports_dir=lake / "reports",
        warehouse_path=lake / "warehouse" / "vct.duckdb",
    )
    assert {r.status for r in run_ingest(settings)} == {"ingested"}
    assert run_dbt(settings, ["build"]), "dbt build failed on the real sample"
    return settings


def _q(settings, sql: str) -> list[tuple]:
    con = duckdb.connect(str(settings.warehouse_path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_no_check_fails_on_real_data(built) -> None:
    assert not [c for c in collect_dbt_results(dbt_target_dir(built)) if c.status == "fail"]


def test_nrg_mislabel_is_corrected(built) -> None:
    raw = (SAMPLE / "vct_2026" / "matches" / "scores.csv").read_text(encoding="utf-8")
    assert "Mega Minors" in raw  # the defect is really in the source rows
    assert _q(built, "select count(*) from core.fct_matches where 'Mega Minors' in (team_a_name, team_b_name)") == [
        (0,)
    ]
    ids = _q(
        built,
        """select distinct case when team_a_name = 'NRG' then team_a_id else team_b_id end
                       from core.fct_matches where 'NRG' in (team_a_name, team_b_name)""",
    )
    assert ids == [(1034,)]


def test_side_inference_matches_ground_truth(built) -> None:
    rates = dict(
        _q(
            built,
            """select check_name, sum(agreeing) * 1.0 / sum(compared)
                              from monitoring.mon_side_validation group by 1""",
        )
    )
    assert rates["inference_vs_ground_truth"] == 1.0
    assert rates["reported_split_vs_ground_truth"] < 0.9
