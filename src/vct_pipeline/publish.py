"""Publish gold: export warehouse marts to Parquet for downstream consumers.

Why a publish step instead of letting consumers read the DuckDB file:
* Decoupling: DuckDB allows one writer per file, so a dashboard holding the warehouse
  open would block the next pipeline run. Published Parquet has no such lock.
* A quality gate: publish only runs when the data quality report has no failures, so
  consumers never see a build that failed its checks.
* Portability: Parquet in lake/gold/ maps one-to-one onto an object-store prefix
  (s3://.../gold/, gs://.../gold/) in a cloud deployment; see docs/cloud_deployment.md.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from .config import Settings

log = logging.getLogger(__name__)
PUBLISHED_SCHEMAS = ("core", "analytics", "monitoring")


def _manifest_models(settings: Settings) -> set[tuple[str, str]] | None:
    """(schema, table) of every model in dbt's current manifest, or None if unavailable.

    Used so that tables left behind by deleted or renamed models are never published.
    """
    manifest = settings.dbt_target_dir / "manifest.json"
    if not manifest.exists():
        return None
    nodes = json.loads(manifest.read_text(encoding="utf-8")).get("nodes", {})
    return {
        (n.get("schema"), n.get("alias") or n.get("name")) for n in nodes.values() if n.get("resource_type") == "model"
    }


def publish_gold(settings: Settings, dq_status: str | None = None) -> dict:
    if not settings.warehouse_path.exists():
        raise FileNotFoundError(f"Warehouse not found at {settings.warehouse_path}; run `vct transform`.")
    published_at = datetime.now(UTC).isoformat()
    catalog: dict = {"published_at": published_at, "dq_status": dq_status, "tables": {}}

    con = duckdb.connect(str(settings.warehouse_path), read_only=True)
    try:
        tables = con.execute(
            "select schema_name, table_name from duckdb_tables() "
            f"where schema_name in {PUBLISHED_SCHEMAS} order by 1, 2"
        ).fetchall()
        current = _manifest_models(settings)
        if current is not None:
            stale = [t for t in tables if t not in current]
            for schema, table in stale:
                log.warning("not publishing %s.%s: not a model in the current dbt manifest", schema, table)
            tables = [t for t in tables if t in current]
        for schema, table in tables:
            out_dir = settings.gold_dir / schema
            out_dir.mkdir(parents=True, exist_ok=True)
            out = out_dir / f"{table}.parquet"
            tmp = out.with_name(out.name + ".tmp")
            con.execute(
                f"copy {schema}.{table} to '{tmp.as_posix()}' (format parquet, compression zstd, row_group_size 100000)"
            ).fetchall()
            os.replace(tmp, out)
            rows = con.execute(f"select count(*) from {schema}.{table}").fetchall()[0][0]
            columns = [r[0] for r in con.execute(f"describe {schema}.{table}").fetchall()]
            catalog["tables"][f"{schema}.{table}"] = {
                "path": str(Path(schema) / f"{table}.parquet"),
                "rows": rows,
                "columns": columns,
            }
            log.info("published %s.%s (%d rows)", schema, table, rows)
    finally:
        con.close()

    catalog_path = settings.gold_dir / "_catalog.json"
    tmp = catalog_path.with_name("_catalog.json.tmp")
    tmp.write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    os.replace(tmp, catalog_path)
    return catalog
