"""Command line interface: `vct <command>` (or `python -m vct_pipeline <command>`).

vct ingest [--seasons 2025 2026] [--force]     raw CSV -> bronze Parquet
vct dq bronze                                  bronze quality gate
vct transform [--select ...]                   dbt build (models + tests)
vct freshness                                  dbt source freshness
vct dq report                                  unified DQ report
vct publish [--force]                          export gold Parquet (gated on DQ)
vct run                                        all of the above, in order
vct stream produce|consume                     Kafka replay demo
vct fixtures --out DIR                         synthetic raw data for tests and CI
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from .config import Settings

log = logging.getLogger("vct")


def _settings(args: argparse.Namespace) -> Settings:
    settings = Settings.from_env()
    overrides = {k: getattr(args, k, None) for k in ("raw_dir", "lake_dir")}
    if overrides.get("lake_dir"):
        lake = Path(overrides["lake_dir"]).resolve()
        overrides["warehouse_path"] = lake / "warehouse" / "vct.duckdb"
    return settings.with_overrides(**overrides)


# ------------------------------------------------------------------------- commands
def cmd_ingest(args: argparse.Namespace) -> int:
    from .ingest import run_ingest

    settings = _settings(args)
    results = run_ingest(
        settings,
        seasons=set(args.seasons) if args.seasons else None,
        tables=set(args.tables) if args.tables else None,
        force=args.force,
        max_workers=args.workers,
    )
    counts = Counter(r.status for r in results)
    rows = sum(r.rows or 0 for r in results if r.status == "ingested")
    print(f"ingest: {dict(counts)}; {rows:,} rows written")
    for r in results:
        if r.status in ("failed", "missing"):
            print(f"  {r.status.upper()} {r.key}: {r.error}")
    return 1 if counts.get("failed") or counts.get("missing") else 0


def cmd_dq_bronze(args: argparse.Namespace) -> int:
    from .quality.checks import run_bronze_checks, worst_status

    checks = run_bronze_checks(_settings(args))
    status = worst_status(checks)
    counts = Counter(c.status for c in checks)
    print(f"bronze gate: {status.upper()} ({dict(counts)})")
    for c in checks:
        if c.status != "pass":
            print(f"  {c.status.upper()} [{c.dimension}] {c.check_name} {c.target}: {c.observed or ''} {c.details}")
    return 1 if status == "fail" else 0


def cmd_transform(args: argparse.Namespace) -> int:
    from .transform import run_dbt

    dbt_args = ["build"]
    if args.select:
        dbt_args += ["--select", *args.select]
    if args.full_refresh:
        dbt_args.append("--full-refresh")
    ok = run_dbt(_settings(args), dbt_args, target=args.target)
    return 0 if ok else 1


def cmd_freshness(args: argparse.Namespace) -> int:
    from .transform import run_dbt

    ok = run_dbt(_settings(args), ["source", "freshness"], target=args.target)
    return 0 if ok else 1


def cmd_dq_report(args: argparse.Namespace, run_id: str | None = None, run_started_at: datetime | None = None) -> int:
    """Write the unified DQ report. Inside `vct run`, run_started_at makes dbt results that
    predate this run count as a failure instead of being reported as current."""
    from .quality.checks import collect_dbt_freshness, collect_dbt_results, run_bronze_checks
    from .quality.report import build_report, write_report
    from .transform import dbt_target_dir

    settings = _settings(args)
    checks = run_bronze_checks(settings) + collect_dbt_results(dbt_target_dir(settings), run_started_at)
    checks += collect_dbt_freshness(dbt_target_dir(settings))
    report = build_report(checks, {"run_id": run_id} if run_id else None)
    paths = write_report(report, settings)
    t = report["totals"]
    print(
        f"dq report: {report['overall_status'].upper()} "
        f"({t['pass']} pass, {t['warn']} warn, {t['fail']} fail) -> {paths['markdown']}"
    )
    return 1 if report["overall_status"] == "fail" else 0


def cmd_publish(args: argparse.Namespace) -> int:
    from .publish import publish_gold

    settings = _settings(args)
    report_path = settings.reports_dir / "dq_report.json"
    status = None
    if report_path.exists():
        status = json.loads(report_path.read_text(encoding="utf-8")).get("overall_status")
    if status == "fail" and not args.force:
        print("publish: BLOCKED - the latest DQ report has failures (use --force to override)")
        return 1
    catalog = publish_gold(settings, dq_status=status)
    print(f"publish: {len(catalog['tables'])} tables -> {settings.gold_dir}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    """Full pipeline: ingest -> bronze gate -> dbt build -> DQ report -> publish."""
    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(UTC)
    steps = [
        ("ingest", lambda: cmd_ingest(args)),
        ("bronze quality gate", lambda: cmd_dq_bronze(args)),
        ("transform (dbt build)", lambda: cmd_transform(args)),
    ]
    for name, step in steps:
        print(f"== {name}")
        if step() != 0:
            print(f"== stopped: {name} failed")
            cmd_dq_report(args, run_id, started_at)  # still record what happened
            return 1
    print("== data quality report")
    dq_rc = cmd_dq_report(args, run_id, started_at)
    if dq_rc != 0:
        print("== stopped: data quality failures; gold not published")
        return 1
    print("== publish gold")
    return cmd_publish(args)


def cmd_stream_produce(args: argparse.Namespace) -> int:
    from .streaming.producer import run_producer

    sent = run_producer(
        _settings(args),
        game_ids=args.game_ids,
        latest=args.latest,
        bootstrap=args.bootstrap,
        topic=args.topic,
        speed=args.speed,
        out=args.out,
    )
    print(f"produced {sent} events")
    return 0


def cmd_stream_consume(args: argparse.Namespace) -> int:
    from .streaming.consumer import run_consumer

    stats = run_consumer(
        _settings(args),
        bootstrap=args.bootstrap,
        topic=args.topic,
        group_id=args.group_id,
        source_file=args.source_file,
        max_events=args.max_events,
        idle_timeout_s=args.idle_timeout,
    )
    print(f"consumed: {stats}")
    return 0


def cmd_docs(args: argparse.Namespace) -> int:
    from .config import PROJECT_ROOT
    from .docs import docs_target_dir, generate_data_dictionary

    settings = _settings(args)
    out = Path(args.out) if args.out else PROJECT_ROOT / "docs" / "data_dictionary.md"
    path = generate_data_dictionary(settings, out)
    print(f"data dictionary -> {path}; dbt docs site -> {docs_target_dir(settings) / 'index.html'}")
    return 0


def cmd_fixtures(args: argparse.Namespace) -> int:
    from .fixtures import generate_fixtures

    out = generate_fixtures(Path(args.out), seed=args.seed)
    print(f"synthetic raw data written to {out}")
    return 0


# ------------------------------------------------------------------------- parser
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="vct", description="VCT data platform pipeline")
    parser.add_argument("--raw-dir", dest="raw_dir", help="folder containing vct_2021 ... (env VCT_RAW_DIR)")
    parser.add_argument("--lake-dir", dest="lake_dir", help="lake output folder (env VCT_LAKE_DIR)")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_ingest_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--seasons", nargs="*", type=int, help="only these seasons")
        p.add_argument("--tables", nargs="*", help="only these tables")
        p.add_argument("--force", action="store_true", help="re-ingest unchanged files")
        p.add_argument("--workers", type=int, default=4)

    def add_dbt_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--target", default=None, help="dbt target (default: dev)")
        p.add_argument("--select", nargs="*", help="dbt selection")
        p.add_argument("--full-refresh", action="store_true")

    p = sub.add_parser("ingest", help="raw CSV -> bronze Parquet")
    add_ingest_args(p)
    p.set_defaults(func=cmd_ingest)

    dq = sub.add_parser("dq", help="data quality").add_subparsers(dest="dq_command", required=True)
    dq.add_parser("bronze", help="bronze quality gate").set_defaults(func=cmd_dq_bronze)
    dq.add_parser("report", help="unified DQ report").set_defaults(func=cmd_dq_report)

    p = sub.add_parser("transform", help="dbt build (models + tests)")
    add_dbt_args(p)
    p.set_defaults(func=cmd_transform)

    p = sub.add_parser("freshness", help="dbt source freshness")
    p.add_argument("--target", default=None)
    p.set_defaults(func=cmd_freshness)

    p = sub.add_parser("publish", help="export gold Parquet")
    p.add_argument("--force", action="store_true", help="publish even if DQ failed")
    p.set_defaults(func=cmd_publish)

    p = sub.add_parser("run", help="full pipeline")
    add_ingest_args(p)
    add_dbt_args(p)
    p.set_defaults(func=cmd_run)

    stream = sub.add_parser("stream", help="Kafka replay demo").add_subparsers(dest="stream_command", required=True)
    p = stream.add_parser("produce", help="replay games as round events")
    p.add_argument("--game-ids", nargs="*", type=int)
    p.add_argument("--latest", type=int, default=3, help="replay the N most recent games")
    p.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers (omit with --out)")
    p.add_argument("--topic", default="vct.round-events")
    p.add_argument("--speed", type=float, default=20.0, help="replay speed multiplier (0 = no delay)")
    p.add_argument("--out", help="write events to a JSONL file instead of Kafka")
    p.set_defaults(func=cmd_stream_produce)
    p = stream.add_parser("consume", help="maintain live game state from events")
    p.add_argument("--bootstrap", default=None)
    p.add_argument("--topic", default="vct.round-events")
    p.add_argument("--group-id", default="vct-live-scoreboard")
    p.add_argument("--source-file", help="read events from a JSONL file instead of Kafka")
    p.add_argument("--max-events", type=int)
    p.add_argument("--idle-timeout", type=float, default=None, help="stop after N idle seconds")
    p.set_defaults(func=cmd_stream_consume)

    p = sub.add_parser("docs", help="dbt docs + Markdown data dictionary")
    p.add_argument("--out", help="output path (default docs/data_dictionary.md)")
    p.set_defaults(func=cmd_docs)

    p = sub.add_parser("fixtures", help="write synthetic raw data")
    p.add_argument("--out", required=True)
    p.add_argument("--seed", type=int, default=7)
    p.set_defaults(func=cmd_fixtures)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return int(args.func(args) or 0)


if __name__ == "__main__":
    sys.exit(main())
