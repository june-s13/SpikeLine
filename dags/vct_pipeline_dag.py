"""Airflow DAG: weekly VCT pipeline run.

    detect_changes ──► ingest_season (mapped, one per changed season) ─┐
                   └─► ingest_reference ───────────────────────────────┤
                                                                       ▼
                                                   bronze_quality_gate
                                                                       ▼
                                          dbt_build ──► dbt_source_freshness
                                                                       ▼
                                                   dq_report (runs even if dbt failed)
                                                                       ▼
                                                   quality_allows_publish (short circuit)
                                                                       ▼
                                                   publish_gold ──► Asset("vct://gold")

Design notes
* Change detection first: when no source file's content hash changed, the run
  short-circuits after one cheap task (params.force overrides).
* Seasons are ingested as dynamically mapped tasks, at most 3 at a time. Ingestion state
  is partition-scoped, so parallel tasks never write the same state file.
* dbt runs through vct_pipeline.transform.run_dbt, the same code path as the CLI, as one
  task because DuckDB allows a single writer. On a warehouse such as
  BigQuery or Snowflake it could be split per layer or per model (e.g. with Cosmos).
* The DQ report always runs, so a failed run still leaves a record of why; publishing
  is gated on that report.
* publish_gold emits an Asset, so downstream DAGs can be scheduled on fresh gold data
  instead of on a clock.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum

try:  # Airflow 3
    from airflow.sdk import Asset, Param, dag, get_current_context, task
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:  # Airflow 2.10+
    from airflow.datasets import Dataset as Asset
    from airflow.decorators import dag, task
    from airflow.exceptions import AirflowFailException
    from airflow.models.param import Param
    from airflow.operators.python import get_current_context

GOLD_ASSET = Asset("vct://gold")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
}


def _settings():
    from vct_pipeline.config import Settings

    return Settings.from_env()


@dag(
    dag_id="vct_pipeline",
    description="VCT esports data: raw CSV -> bronze -> dbt star schema -> gold, with data quality gates",
    schedule="0 9 * * 1",  # Mondays 09:00 UTC, after a weekend of matches
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "force": Param(False, type="boolean", description="Re-ingest and rebuild even if nothing changed"),
        "seasons": Param([], type="array", description="Limit ingestion to these seasons (empty = all)"),
    },
    tags=["vct", "medallion", "dbt", "data-quality"],
    doc_md=__doc__,
)
def vct_pipeline():
    @task.short_circuit
    def detect_changes() -> bool:
        """True when any raw file's content hash differs from the last successful ingest."""
        from vct_pipeline.contracts import load_contracts
        from vct_pipeline.ingest import Manifest, discover_sources, file_sha256

        params = get_current_context()["params"]
        if params["force"]:
            return True
        settings = _settings()
        manifest = Manifest(settings.meta_dir).load()
        seasons = set(params["seasons"]) or None
        files, missing = discover_sources(settings, load_contracts(settings.contracts_path), seasons)
        changed = [f.key for f in files if (manifest.get(f.key) or {}).get("sha256") != file_sha256(f.path)]
        print(f"{len(changed)} changed of {len(files)} files; {len(missing)} required files missing")
        return bool(changed or missing)

    @task
    def list_seasons() -> list[int]:
        import re

        params = get_current_context()["params"]
        settings = _settings()
        found = sorted(int(m.group(1)) for p in settings.raw_dir.iterdir() if (m := re.match(r"^vct_(\d{4})$", p.name)))
        return [s for s in found if not params["seasons"] or s in params["seasons"]]

    @task(max_active_tis_per_dagrun=3)
    def ingest_season(season: int) -> list[dict]:
        from vct_pipeline.contracts import load_contracts
        from vct_pipeline.ingest import run_ingest

        settings = _settings()
        season_tables = {t.name for t in load_contracts(settings.contracts_path).season_tables()}
        ctx = get_current_context()
        results = run_ingest(
            settings,
            seasons={season},
            tables=season_tables,
            force=ctx["params"]["force"],
            batch_id=f"airflow-{ctx['run_id']}",
        )
        return [r.to_dict() for r in results]

    @task
    def ingest_reference() -> list[dict]:
        from vct_pipeline.contracts import load_contracts
        from vct_pipeline.ingest import run_ingest

        settings = _settings()
        reference = {t.name for t in load_contracts(settings.contracts_path).reference_tables()}
        ctx = get_current_context()
        results = run_ingest(
            settings, tables=reference, force=ctx["params"]["force"], batch_id=f"airflow-{ctx['run_id']}"
        )
        return [r.to_dict() for r in results]

    @task
    def bronze_quality_gate(season_results: list[list[dict]], reference_results: list[dict]) -> str:
        from vct_pipeline.ingest import IngestResult
        from vct_pipeline.quality.checks import run_bronze_checks, worst_status

        results = [IngestResult(**r) for batch in season_results for r in batch]
        results += [IngestResult(**r) for r in reference_results]
        checks = run_bronze_checks(_settings(), results)
        for c in checks:
            if c.status != "pass":
                print(f"{c.status.upper():5} [{c.dimension}] {c.check_name} {c.target}: {c.observed} {c.details}")
        status = worst_status(checks)
        if status == "fail":
            raise AirflowFailException("Bronze quality gate failed; transformation skipped.")
        return status

    @task(retries=1)
    def dbt_build() -> None:
        """dbt build (models + tests) through the same code path as `vct transform`."""
        from vct_pipeline.transform import run_dbt

        if not run_dbt(_settings(), ["build"]):
            raise RuntimeError("dbt build failed: a model errored or an error-severity test failed")

    @task(trigger_rule="all_done", retries=0)
    def dbt_source_freshness() -> None:
        """Runs after the build (DuckDB allows one writer, so not in parallel) and never
        blocks it: it only measures, and the DQ report shows the result."""
        from vct_pipeline.transform import run_dbt

        if not run_dbt(_settings(), ["source", "freshness"]):
            raise RuntimeError("source freshness above error threshold")

    @task(trigger_rule="all_done", retries=0)
    def dq_report() -> str:
        from vct_pipeline.quality.checks import collect_dbt_freshness, collect_dbt_results, run_bronze_checks
        from vct_pipeline.quality.report import build_report, write_report

        settings = _settings()
        ctx = get_current_context()
        target = settings.dbt_target_dir
        run_started = ctx["dag_run"].start_date  # dbt results older than this are stale
        checks = run_bronze_checks(settings) + collect_dbt_results(target, run_started)
        checks += collect_dbt_freshness(target)
        report = build_report(checks, {"run_id": ctx["run_id"], "dag_id": ctx["dag"].dag_id})
        paths = write_report(report, settings)
        print(paths["markdown"].read_text(encoding="utf-8")[:4000])
        return report["overall_status"]

    @task.short_circuit
    def quality_allows_publish(status: str) -> bool:
        print(f"DQ status: {status}")
        return status != "fail"

    @task(outlets=[GOLD_ASSET])
    def publish_gold(status: str) -> dict:
        from vct_pipeline.publish import publish_gold as publish

        catalog = publish(_settings(), dq_status=status)
        return {name: meta["rows"] for name, meta in catalog["tables"].items()}

    changed = detect_changes()
    seasons = list_seasons()
    season_results = ingest_season.expand(season=seasons)
    reference_results = ingest_reference()
    changed >> [seasons, reference_results]

    gate = bronze_quality_gate(season_results, reference_results)
    status = dq_report()
    gate >> dbt_build() >> dbt_source_freshness() >> status
    quality_allows_publish(status) >> publish_gold(status)


vct_pipeline()
