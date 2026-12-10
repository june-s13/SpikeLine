from datetime import UTC, datetime

from vct_pipeline.ingest import IngestResult, run_ingest
from vct_pipeline.quality.checks import run_bronze_checks, worst_status
from vct_pipeline.quality.report import build_report, render_markdown


def _result(**kw) -> IngestResult:
    base = dict(
        table="scores",
        season=2026,
        source_path="/nonexistent.csv",
        status="ingested",
        batch_id="b1",
        schema_version="v1",
        rows=100,
    )
    return IngestResult(**{**base, **kw})


def test_contract_violation_fails_gate(make_settings, tmp_path) -> None:
    checks = run_bronze_checks(
        make_settings(tmp_path),
        [_result(status="failed", error="Schema drift in scores: ...", rows=None)],
        now=datetime(2026, 12, 1, tzinfo=UTC),
        content=False,
    )
    assert worst_status(checks) == "fail"
    assert any(c.check_name == "schema_contract" and c.status == "fail" for c in checks)


def test_shrinking_volume_warns(make_settings, tmp_path) -> None:
    checks = run_bronze_checks(
        make_settings(tmp_path),
        [_result(rows=80, previous_rows=100)],
        now=datetime(2026, 12, 1, tzinfo=UTC),
        content=False,
    )
    volume = [c for c in checks if c.check_name == "volume_change"]
    assert volume and volume[0].status == "warn"


def test_stale_latest_season_warns(make_settings, tmp_path) -> None:
    checks = run_bronze_checks(
        make_settings(tmp_path), [_result(season=2024)], now=datetime(2026, 12, 1, tzinfo=UTC), content=False
    )
    season = next(c for c in checks if c.check_name == "latest_season_present")
    assert season.status == "warn" and season.observed == "2024"


def test_missing_file_fails(make_settings, tmp_path) -> None:
    checks = run_bronze_checks(
        make_settings(tmp_path), [_result(status="missing", rows=None, error="not found")], content=False
    )
    assert worst_status(checks) == "fail"


def test_content_checks_on_synthetic_data(synthetic_raw, make_settings) -> None:
    settings = make_settings(synthetic_raw)
    results = run_ingest(settings)
    checks = run_bronze_checks(settings, results, now=datetime(2024, 12, 1, tzinfo=UTC))
    dupes = [c for c in checks if c.check_name == "exact_duplicate_rows" and c.target == "overview/2022"]
    assert dupes and dupes[0].status == "warn"  # the fixture plants one duplicate row
    assert worst_status(checks) == "warn"


def test_report_summarizes_by_status_and_dimension(make_settings, tmp_path) -> None:
    checks = run_bronze_checks(
        make_settings(tmp_path),
        [_result(rows=80, previous_rows=100)],
        now=datetime(2026, 12, 1, tzinfo=UTC),
        content=False,
    )
    report = build_report(checks, {"run_id": "test"})
    assert report["overall_status"] == "warn"
    assert report["totals"]["warn"] >= 1
    md = render_markdown(report)
    assert "volume_change" in md and "WARN" in md


def test_stale_dbt_results_are_not_reported_as_current(tmp_path) -> None:
    import json

    from vct_pipeline.quality.checks import collect_dbt_results

    (tmp_path / "manifest.json").write_text(json.dumps({"nodes": {}}))
    (tmp_path / "run_results.json").write_text(
        json.dumps({"metadata": {"generated_at": "2026-01-01T00:00:00Z"}, "args": {"which": "build"}, "results": []})
    )
    stale = collect_dbt_results(tmp_path, not_before=datetime(2026, 2, 1, tzinfo=UTC))
    assert [(c.check_name, c.status) for c in stale] == [("dbt_results_current", "fail")]
    assert collect_dbt_results(tmp_path, not_before=datetime(2025, 12, 1, tzinfo=UTC)) == []
