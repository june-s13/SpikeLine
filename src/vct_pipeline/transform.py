"""Run dbt in a subprocess with the project's paths exported.

A subprocess (instead of dbt's in-process dbtRunner) keeps dbt's DuckDB connection out of
our process, so publishing and reporting can open the warehouse afterwards. It also
mirrors how an orchestrator runs dbt.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

from .config import Settings

log = logging.getLogger(__name__)


def dbt_command() -> list[str]:
    exe = shutil.which("dbt")
    if exe:
        return [exe]
    # Fallback when the console script is not on PATH (some virtualenv setups on Windows).
    return [sys.executable, "-c", "from dbt.cli.main import cli; cli()"]


def run_dbt(settings: Settings, args: list[str], target: str | None = None) -> bool:
    """Invoke a dbt command (e.g. ['build'] or ['source', 'freshness']). Returns success."""
    settings.export_env()
    settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    project = str(settings.dbt_project_dir)
    cmd = [*dbt_command(), *args, "--project-dir", project, "--profiles-dir", project]
    if target:
        cmd += ["--target", target]
    log.info("running: %s", " ".join(cmd))
    completed = subprocess.run(cmd, env=os.environ.copy(), check=False)
    if completed.returncode != 0:
        log.error("dbt exited with code %s", completed.returncode)
    return completed.returncode == 0


def dbt_target_dir(settings: Settings) -> Path:
    return settings.dbt_target_dir
