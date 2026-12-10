"""The data quality report: one JSON and one Markdown file per run, plus an append-only history.

The history (lake/_meta/dq_history.jsonl) is what turns single runs into trends: the
dashboard's Data Health page reads it to show whether quality is improving or drifting.
"""

from __future__ import annotations

import json
import os
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from ..config import Settings
from .checks import STATUS_RANK, CheckResult, worst_status

ICON = {"pass": "PASS", "warn": "WARN", "fail": "FAIL"}

# Monitoring tables summarized in the report (warehouse -> per-season headline metrics).
MONITORING_QUERIES = {
    "Entity resolution": """
        select season, check_name, round(rate, 4) as rate, numerator, denominator
        from monitoring.mon_key_resolution order by check_name, season""",
    "Side attribution vs ground truth": """
        select season, check_name, round(agreement_rate, 4) as agreement_rate, compared
        from monitoring.mon_side_validation order by check_name, season""",
    "Reconciliation with vlr.gg aggregates": """
        select season, round(avg(is_match::int), 4) as match_rate, count(*) as compared
        from monitoring.mon_player_totals_reconciliation group by season order by season""",
    "Reviewed entity corrections": """
        select source_name, corrected_name, source_table, season, rows_corrected
        from monitoring.mon_entity_corrections order by source_table, season""",
}


def build_report(checks: list[CheckResult], run_context: dict | None = None) -> dict:
    by_status = Counter(c.status for c in checks)
    by_dimension: dict[str, Counter] = {}
    for c in checks:
        by_dimension.setdefault(c.dimension, Counter())[c.status] += 1
    return {
        "run_id": (run_context or {}).get("run_id") or uuid.uuid4().hex[:12],
        "generated_at": datetime.now(UTC).isoformat(),
        "overall_status": worst_status(checks),
        "totals": {s: by_status.get(s, 0) for s in ("pass", "warn", "fail")},
        "by_dimension": {d: dict(v) for d, v in sorted(by_dimension.items())},
        "context": run_context or {},
        "checks": [
            c.to_dict()
            for c in sorted(
                checks, key=lambda c: (-STATUS_RANK[c.status], c.layer, c.dimension, c.check_name, c.target)
            )
        ],
    }


def _monitoring_snapshot(warehouse_path: Path) -> dict[str, list[dict]]:
    if not warehouse_path.exists():
        return {}
    snapshot: dict[str, list[dict]] = {}
    try:
        con = duckdb.connect(str(warehouse_path), read_only=True)
    except duckdb.Error:
        return {}
    try:
        for title, sql in MONITORING_QUERIES.items():
            try:
                cur = con.execute(sql)
                cols = [d[0] for d in cur.description]
                snapshot[title] = [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
            except duckdb.Error:
                continue
    finally:
        con.close()
    return snapshot


def _md_table(rows: list[dict], limit: int = 60) -> str:
    if not rows:
        return "_No rows._\n"
    cols = list(rows[0])
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in rows[:limit]:
        lines.append("| " + " | ".join("" if row[c] is None else str(row[c]).replace("|", "\\|") for c in cols) + " |")
    if len(rows) > limit:
        lines.append(f"\n_{len(rows) - limit} more rows in the JSON report._")
    return "\n".join(lines) + "\n"


def render_markdown(report: dict, snapshot: dict[str, list[dict]] | None = None) -> str:
    t = report["totals"]
    out = [
        "# VCT pipeline data quality report",
        "",
        f"- Run: `{report['run_id']}`  ",
        f"- Generated: {report['generated_at']}  ",
        f"- Overall: **{ICON[report['overall_status']]}** ({t['pass']} pass, {t['warn']} warn, {t['fail']} fail)",
        "",
        "## By dimension",
        "",
        "| dimension | pass | warn | fail |",
        "|---|---|---|---|",
    ]
    for dim, counts in report["by_dimension"].items():
        out.append(f"| {dim} | {counts.get('pass', 0)} | {counts.get('warn', 0)} | {counts.get('fail', 0)} |")
    problems = [c for c in report["checks"] if c["status"] != "pass"]
    out += ["", "## Failures and warnings", ""]
    if problems:
        out.append(
            _md_table(
                [
                    {
                        "status": ICON[c["status"]],
                        "layer": c["layer"],
                        "dimension": c["dimension"],
                        "check": c["check_name"],
                        "target": c["target"],
                        "observed": c["observed"],
                        "details": (c["details"] or "")[:160],
                    }
                    for c in problems
                ],
                limit=200,
            )
        )
    else:
        out.append("None.\n")
    for title, rows in (snapshot or {}).items():
        out += [f"## {title}", "", _md_table(rows)]
    out += ["", f"_{len(report['checks'])} checks in total; see dq_report.json for every result._", ""]
    return "\n".join(out)


def write_report(report: dict, settings: Settings) -> dict[str, Path]:
    """Write dq_report.json / dq_report.md and append each check to the history log."""
    settings.reports_dir.mkdir(parents=True, exist_ok=True)
    snapshot = _monitoring_snapshot(settings.warehouse_path)
    report = {**report, "monitoring": snapshot}

    json_path = settings.reports_dir / "dq_report.json"
    md_path = settings.reports_dir / "dq_report.md"
    for path, text in (
        (json_path, json.dumps(report, indent=2, default=str)),
        (md_path, render_markdown(report, snapshot)),
    ):
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)

    settings.meta_dir.mkdir(parents=True, exist_ok=True)
    with open(settings.meta_dir / "dq_history.jsonl", "a", encoding="utf-8") as fh:
        for c in report["checks"]:
            fh.write(json.dumps({"run_id": report["run_id"], "generated_at": report["generated_at"], **c}) + "\n")
    return {"json": json_path, "markdown": md_path}
