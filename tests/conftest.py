"""Shared pytest fixtures."""

from __future__ import annotations

from pathlib import Path

import pytest

from vct_pipeline.config import PROJECT_ROOT, Settings
from vct_pipeline.fixtures import generate_fixtures


@pytest.fixture(scope="session")
def synthetic_raw(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Synthetic raw data in the Kaggle layout (vct_2022/, vct_2024/, all_ids/)."""
    return generate_fixtures(tmp_path_factory.mktemp("raw"))


@pytest.fixture
def make_settings(tmp_path: Path):
    """Factory for Settings pointing at a temporary lake."""

    def _make(raw_dir: Path, lake_dir: Path | None = None) -> Settings:
        lake = lake_dir or tmp_path / "lake"
        return Settings(
            raw_dir=raw_dir,
            lake_dir=lake,
            contracts_path=PROJECT_ROOT / "config" / "contracts.yml",
            dbt_project_dir=PROJECT_ROOT / "dbt",
            reports_dir=lake / "reports",
            warehouse_path=lake / "warehouse" / "vct.duckdb",
        )

    return _make
