"""Data quality checks.

Two layers feed one report:
* Bronze gate (Python): runs right after ingestion, before any transformation. It checks
  that files arrived, honour their contracts, have plausible volumes, are fresh, and carry
  their key columns. A failure here stops the pipeline before bad data spreads.
* Warehouse (dbt): the dbt tests and monitoring SLOs. Their results are read from dbt's
  run artifacts, so the report shows one picture across both layers.

Every check is tagged with a dimension: completeness, validity, uniqueness, consistency,
accuracy or timeliness.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from ..config import Settings
from ..contracts import load_contracts
from ..ingest import IngestResult

STATUS_RANK = {"pass": 0, "warn": 1, "fail": 2}
# Rows without their identifying columns are unusable. A trickle is reported; more than 1%
# means something structural broke upstream, so the pipeline stops.
KEY_NULL_FAIL_FRACTION = 0.01
# Columns that identify a series; if these are missing, nothing downstream can join.
KEY_COLUMNS = {
    "scores": ["tournament", "stage", "match_type", "match_name"],
    "maps_scores": ["tournament", "stage", "match_type", "match_name", "map"],
    "overview": ["tournament", "match_name", "map", "player", "team"],
    "eco_rounds": ["tournament", "match_name", "map", "round_number", "team"],
    "tournaments_stages_matches_games_ids": ["match_id", "game_id"],
}


@dataclass
class CheckResult:
    check_name: str
    layer: str  # bronze | warehouse
    dimension: str  # completeness | validity | uniqueness | consistency | accuracy | timeliness
    target: str
    status: str  # pass | warn | fail
    observed: str | None = None
    threshold: str | None = None
    details: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[tuple]:
    # fetchall() completes the result, which DuckDB 2.x requires before the next query.
    return con.execute(sql).fetchall()


def latest_batch_results(meta_dir: Path) -> list[IngestResult]:
    """Results of the most recent ingest batch, read from the append-only ingest log."""
    log_path = meta_dir / "ingest_log.jsonl"
    if not log_path.exists():
        return []
    records = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line]
    if not records:
        return []
    last_batch = records[-1]["batch_id"]
    return [IngestResult(**r) for r in records if r["batch_id"] == last_batch]


# --------------------------------------------------------------------- bronze checks
def _ingest_checks(results: list[IngestResult]) -> list[CheckResult]:
    checks: list[CheckResult] = []
    for r in results:
        target = r.key
        if r.status == "missing":
            checks.append(
                CheckResult("required_file_present", "bronze", "completeness", target, "fail", details=r.error or "")
            )
            continue
        if r.status == "failed":
            drift = r.error is not None and "Schema drift" in r.error
            checks.append(
                CheckResult(
                    "schema_contract" if drift else "file_ingested",
                    "bronze",
                    "validity" if drift else "completeness",
                    target,
                    "fail",
                    details=r.error or "",
                )
            )
            continue
        checks.append(CheckResult("schema_contract", "bronze", "validity", target, "pass", observed=r.schema_version))
        if r.rows == 0:
            checks.append(
                CheckResult(
                    "non_empty", "bronze", "completeness", target, "fail", observed="0 rows", threshold="> 0 rows"
                )
            )
        if r.rejected_rows:
            checks.append(
                CheckResult(
                    "malformed_rows",
                    "bronze",
                    "validity",
                    target,
                    "warn",
                    observed=f"{r.rejected_rows} rows quarantined",
                    threshold="0",
                    details="Rows with the wrong column count were moved to lake/quarantine/.",
                )
            )
        # Volume: a past season's file should not shrink; any season should not jump wildly.
        if r.status == "ingested" and r.previous_rows and r.rows is not None:
            change = (r.rows - r.previous_rows) / r.previous_rows
            if change < -0.05 or abs(change) > 0.5:
                checks.append(
                    CheckResult(
                        "volume_change",
                        "bronze",
                        "consistency",
                        target,
                        "warn",
                        observed=f"{r.previous_rows} -> {r.rows} rows ({change:+.1%})",
                        threshold="no shrink > 5%, no change > 50%",
                        details="A re-export changed volume unexpectedly; check upstream before trusting it.",
                    )
                )
    return checks


def _freshness_checks(settings: Settings, results: list[IngestResult], now: datetime) -> list[CheckResult]:
    checks: list[CheckResult] = []
    seasons = sorted({r.season for r in results if r.season is not None and r.status != "missing"})
    if seasons:
        latest = seasons[-1]
        status = "pass" if latest >= now.year else "warn"
        checks.append(
            CheckResult(
                "latest_season_present",
                "bronze",
                "timeliness",
                "raw",
                status,
                observed=str(latest),
                threshold=f">= {now.year}",
                details="" if status == "pass" else "The newest season folder is behind the calendar year.",
            )
        )

    max_age_days = float(os.environ.get("VCT_SOURCE_MAX_AGE_DAYS", "30"))
    mtimes = [
        Path(r.source_path).stat().st_mtime for r in results if r.status != "missing" and Path(r.source_path).exists()
    ]
    if mtimes:
        age_days = (now.timestamp() - max(mtimes)) / 86400
        checks.append(
            CheckResult(
                "source_export_age",
                "bronze",
                "timeliness",
                "raw",
                "pass" if age_days <= max_age_days else "warn",
                observed=f"{age_days:.1f} days",
                threshold=f"<= {max_age_days:.0f} days",
                details="Age of the newest raw file. Older means the upstream export has not refreshed.",
            )
        )
    return checks


def _content_checks(settings: Settings) -> list[CheckResult]:
    checks: list[CheckResult] = []
    con = duckdb.connect()
    try:
        for table, columns in KEY_COLUMNS.items():
            pattern = settings.bronze_dir / table / "**" / "*.parquet"
            if not list((settings.bronze_dir / table).glob("**/*.parquet")):
                continue
            src = f"read_parquet('{pattern.as_posix()}', union_by_name = true)"
            null_terms = " or ".join(f"{c} is null" for c in columns)
            for season, total, nulls in _rows(
                con,
                f"""
                select _season, count(*), count(*) filter (where {null_terms})
                from {src} group by _season order by _season""",
            ):
                fraction = nulls / total if total else 0.0
                status = "pass" if nulls == 0 else ("warn" if fraction <= KEY_NULL_FAIL_FRACTION else "fail")
                checks.append(
                    CheckResult(
                        "key_columns_not_null",
                        "bronze",
                        "completeness",
                        f"{table}/{season}",
                        status,
                        observed=f"{nulls} rows ({fraction:.3%} of {total})",
                        threshold=f"warn > 0, fail > {KEY_NULL_FAIL_FRACTION:.0%}",
                        details=f"Rows missing one of: {', '.join(columns)}. They cannot be joined and "
                        "are dropped downstream."
                        if nulls
                        else "",
                    )
                )
            columns_all = [r[0] for r in _rows(con, f"describe select * from {src}")]
            business = ", ".join(f'"{c}"' for c in columns_all if not c.startswith("_"))
            for season, total, distinct in _rows(
                con,
                f"""
                select _season, count(*), count(distinct ({business}))
                from {src} group by _season order by _season""",
            ):
                dupes = total - distinct
                checks.append(
                    CheckResult(
                        "exact_duplicate_rows",
                        "bronze",
                        "uniqueness",
                        f"{table}/{season}",
                        "pass" if dupes == 0 else "warn",
                        observed=f"{dupes} duplicate rows",
                        threshold="0",
                        details="Removed in staging (dedupe within each source file)." if dupes else "",
                    )
                )
    finally:
        con.close()
    return checks


def run_bronze_checks(
    settings: Settings,
    results: list[IngestResult] | None = None,
    now: datetime | None = None,
    content: bool = True,
) -> list[CheckResult]:
    """Run the bronze gate. Uses the latest ingest batch if `results` is not given."""
    now = now or datetime.now(UTC)
    results = results if results is not None else latest_batch_results(settings.meta_dir)
    if not results:
        return [
            CheckResult(
                "ingest_ran",
                "bronze",
                "completeness",
                "raw",
                "fail",
                details="No ingest results found; run `vct ingest` first.",
            )
        ]
    contracts = load_contracts(settings.contracts_path)
    unknown = sorted({r.table for r in results} - set(contracts.tables))
    checks = _ingest_checks(results) + _freshness_checks(settings, results, now)
    if unknown:
        checks.append(CheckResult("known_tables", "bronze", "validity", ",".join(unknown), "warn"))
    if content:
        checks += _content_checks(settings)
    return checks


# --------------------------------------------------------------------- dbt results
def collect_dbt_results(dbt_target_dir: Path, not_before: datetime | None = None) -> list[CheckResult]:
    """Convert dbt test results (run_results.json + manifest.json) into CheckResults.

    not_before: start of the current pipeline run. Artifacts generated earlier belong to a
    previous build (for example when this run's dbt step crashed before writing any), and
    reporting them as current would let an untested build be published.
    """
    run_results_path = dbt_target_dir / "run_results.json"
    manifest_path = dbt_target_dir / "manifest.json"
    if not run_results_path.exists() or not manifest_path.exists():
        return [
            CheckResult(
                "dbt_tests_ran",
                "warehouse",
                "completeness",
                "dbt",
                "fail",
                details=f"No dbt artifacts in {dbt_target_dir}; run `vct transform` first.",
            )
        ]
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    generated_raw = (run_results.get("metadata") or {}).get("generated_at")
    if not_before is not None and generated_raw:
        generated = datetime.fromisoformat(generated_raw.replace("Z", "+00:00"))
        if generated.tzinfo is None:
            generated = generated.replace(tzinfo=UTC)
        if generated < not_before:
            return [
                CheckResult(
                    "dbt_results_current",
                    "warehouse",
                    "timeliness",
                    "dbt",
                    "fail",
                    observed=f"results from {generated.isoformat()}",
                    threshold=f">= {not_before.isoformat()}",
                    details="dbt produced no results in this run (it probably failed before writing them); "
                    "older results are not reported as current.",
                )
            ]
    if (run_results.get("args") or {}).get("which") not in (None, "build", "test"):
        return [
            CheckResult(
                "dbt_tests_ran",
                "warehouse",
                "completeness",
                "dbt",
                "fail",
                details="The latest dbt command did not run tests (expected `dbt build`).",
            )
        ]
    nodes = json.loads(manifest_path.read_text(encoding="utf-8")).get("nodes", {})

    checks: list[CheckResult] = []
    for res in run_results.get("results", []):
        uid = res.get("unique_id", "")
        if not uid.startswith("test."):
            if res.get("status") == "error":
                checks.append(
                    CheckResult(
                        f"build:{uid.split('.')[-1]}",
                        "warehouse",
                        "completeness",
                        uid,
                        "fail",
                        details=(res.get("message") or "")[:500],
                    )
                )
            continue
        node = nodes.get(uid, {})
        meta = (node.get("config") or {}).get("meta") or node.get("meta") or {}
        attached = node.get("attached_node") or ""
        target = (
            attached.split(".")[-1]
            if attached
            else ",".join(d.split(".")[-1] for d in (node.get("depends_on") or {}).get("nodes", []))
        )
        status = {"pass": "pass", "warn": "warn", "fail": "fail", "error": "fail"}.get(res.get("status"), "fail")
        checks.append(
            CheckResult(
                check_name=node.get("name", uid.split(".")[-2]),
                layer="warehouse",
                dimension=meta.get("dq_dimension", "validity"),
                target=target,
                status=status,
                observed=None if res.get("failures") in (None, 0) else f"{res.get('failures')} failing rows",
                threshold=(node.get("config") or {}).get("severity"),
                details=(node.get("description") or "").strip()[:300],
            )
        )
    return checks


def collect_dbt_freshness(dbt_target_dir: Path) -> list[CheckResult]:
    """Convert `dbt source freshness` output (sources.json) into CheckResults."""
    path = dbt_target_dir / "sources.json"
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    checks = []
    for res in data.get("results", []):
        status = {"pass": "pass", "warn": "warn", "error": "fail", "runtime error": "fail"}.get(
            res.get("status"), "fail"
        )
        age = res.get("age")
        checks.append(
            CheckResult(
                "source_freshness",
                "warehouse",
                "timeliness",
                res.get("unique_id", "").split(".")[-1],
                status,
                observed=f"{age / 86400:.1f} days" if isinstance(age, (int, float)) else None,
                threshold="warn > 7d, error > 30d",
            )
        )
    return checks


def worst_status(checks: list[CheckResult]) -> str:
    return max((c.status for c in checks), key=STATUS_RANK.__getitem__, default="pass")
