"""Runtime settings, resolved from environment variables with local-development defaults.

Layout of the lake directory:

    lake/
      bronze/<table>/season=<yyyy>/data.parquet   raw values, snake_case columns, lineage
      bronze/<ref_table>/data.parquet             cross-season registries (all_ids/)
      quarantine/<table>/season=<yyyy>/rejected_rows.jsonl
      warehouse/vct.duckdb                        dbt-built silver and gold models
      gold/<model>.parquet                        published marts (read by the dashboard)
      streaming/                                  live snapshots written by the consumer
      _dbt/target, _dbt/logs                      dbt artifacts for this lake
      _meta/manifest/<table>/<season>.json, ingest_log.jsonl, dq_history.jsonl
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def default_raw_dir() -> Path:
    """Where the Kaggle download is looked for when VCT_RAW_DIR is not set:
    the project's own data/ folder if the season folders were copied there,
    otherwise the folder the project sits in."""
    in_project = PROJECT_ROOT / "data"
    if any(p.is_dir() for p in in_project.glob("vct_20*")):
        return in_project
    return PROJECT_ROOT.parent


def _env_path(name: str, default: Path) -> Path:
    value = os.environ.get(name)
    return Path(value).expanduser().resolve() if value else default.resolve()


@dataclass(frozen=True)
class Settings:
    raw_dir: Path
    lake_dir: Path
    contracts_path: Path
    dbt_project_dir: Path
    reports_dir: Path
    warehouse_path: Path = field(default=None)  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.warehouse_path is None:
            object.__setattr__(self, "warehouse_path", self.lake_dir / "warehouse" / "vct.duckdb")

    # Derived locations ----------------------------------------------------------
    @property
    def bronze_dir(self) -> Path:
        return self.lake_dir / "bronze"

    @property
    def quarantine_dir(self) -> Path:
        return self.lake_dir / "quarantine"

    @property
    def gold_dir(self) -> Path:
        return self.lake_dir / "gold"

    @property
    def streaming_dir(self) -> Path:
        return self.lake_dir / "streaming"

    @property
    def meta_dir(self) -> Path:
        return self.lake_dir / "_meta"

    @property
    def dbt_target_dir(self) -> Path:
        """dbt artifacts (run_results.json, manifest.json), scoped to this lake so results
        from one environment (tests, CI, a local run) are never read as another's."""
        return self.lake_dir / "_dbt" / "target"

    @property
    def reference_raw_dir(self) -> Path:
        return self.raw_dir / "all_ids"

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from VCT_* environment variables.

        VCT_RAW_DIR defaults to data/ when the vct_2021 ... vct_2026 folders from the
        Kaggle download were copied there, and otherwise to the folder the project sits in.
        """
        lake_dir = _env_path("VCT_LAKE_DIR", PROJECT_ROOT / "lake")
        return cls(
            raw_dir=_env_path("VCT_RAW_DIR", default_raw_dir()),
            lake_dir=lake_dir,
            contracts_path=_env_path("VCT_CONTRACTS_PATH", PROJECT_ROOT / "config" / "contracts.yml"),
            dbt_project_dir=_env_path("VCT_DBT_PROJECT_DIR", PROJECT_ROOT / "dbt"),
            reports_dir=_env_path("VCT_REPORTS_DIR", PROJECT_ROOT / "reports"),
            warehouse_path=_env_path("VCT_WAREHOUSE_PATH", lake_dir / "warehouse" / "vct.duckdb"),
        )

    def with_overrides(self, **kwargs: Path) -> Settings:
        return replace(self, **{k: Path(v).resolve() for k, v in kwargs.items() if v is not None})

    def export_env(self) -> None:
        """Expose paths to child tools (dbt reads them in profiles.yml and source definitions)."""
        # Forward slashes: these paths end up inside SQL globs (read_parquet('<lake>/bronze/**'))
        # and DuckDB accepts them on every OS, including Windows.
        os.environ["VCT_RAW_DIR"] = self.raw_dir.as_posix()
        os.environ["VCT_LAKE_DIR"] = self.lake_dir.as_posix()
        os.environ["VCT_WAREHOUSE_PATH"] = self.warehouse_path.as_posix()
        os.environ["VCT_REPORTS_DIR"] = self.reports_dir.as_posix()
        os.environ["DBT_TARGET_PATH"] = self.dbt_target_dir.as_posix()
        os.environ["DBT_LOG_PATH"] = (self.lake_dir / "_dbt" / "logs").as_posix()
