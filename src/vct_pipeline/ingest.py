"""Bronze ingestion: raw CSV -> contract check -> Parquet with lineage columns.

Design choices:
* Every value is stored as a string. Bronze is a faithful copy of the source, and typing,
  cleaning and business rules happen in dbt (silver), where they are tested and documented.
* Lineage columns (_season, _source_file, _source_row_number, _schema_version, _batch_id,
  _ingested_at) make every warehouse row traceable to a line in a raw file. Row number also
  carries meaning: draft_phase has no sequence column, and source order is the draft order.
* Incremental by content hash: unchanged files are skipped, so a scheduled run that finds
  no new data costs seconds. --force reprocesses everything.
* Atomic writes (temp file, then os.replace) so a crash never leaves a half-written
  partition behind for downstream readers.
* Streaming conversion with pyarrow keeps memory flat regardless of file size.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from .config import Settings
from .contracts import (
    ContractSet,
    CsvDialect,
    SchemaDriftError,
    TableContract,
    load_contracts,
    read_header,
    to_snake,
)

log = logging.getLogger(__name__)

SEASON_DIR_RE = re.compile(r"^vct_(\d{4})$")
LINEAGE_FIELDS = [
    pa.field("_season", pa.int16()),
    pa.field("_source_file", pa.string()),
    pa.field("_source_row_number", pa.int64()),
    pa.field("_schema_version", pa.string()),
    pa.field("_batch_id", pa.string()),
    pa.field("_ingested_at", pa.timestamp("us", tz="UTC")),
]
MAX_QUARANTINED_ROWS_STORED = 1000


class IngestError(Exception):
    """A file could not be ingested (contract violation, too many bad rows, I/O)."""


@dataclass(frozen=True)
class SourceFile:
    table: str
    season: int | None
    path: Path
    contract: TableContract

    @property
    def key(self) -> str:
        return f"{self.table}/{self.season if self.season is not None else 'all'}"


@dataclass
class IngestResult:
    table: str
    season: int | None
    source_path: str
    status: str  # ingested | skipped_unchanged | failed | missing
    batch_id: str
    schema_version: str | None = None
    rows: int | None = None
    rejected_rows: int = 0
    previous_rows: int | None = None
    source_bytes: int | None = None
    sha256: str | None = None
    output_path: str | None = None
    duration_s: float | None = None
    error: str | None = None
    ingested_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    @property
    def key(self) -> str:
        return f"{self.table}/{self.season if self.season is not None else 'all'}"

    def to_dict(self) -> dict:
        return asdict(self)


# ------------------------------------------------------------------------- manifest
class Manifest:
    """Latest successful ingest per (table, season), plus an append-only run log.

    State is partition-scoped: one small JSON file per table and season under
    _meta/manifest/. Ingest tasks running in parallel (one Airflow task per season) never
    write the same file, so there is no lost-update race on a shared manifest.
    """

    def __init__(self, meta_dir: Path):
        self.meta_dir = meta_dir
        self.state_dir = meta_dir / "manifest"
        self.log_path = meta_dir / "ingest_log.jsonl"
        self.entries: dict[str, dict] = {}
        self._lock = threading.Lock()

    def _entry_path(self, key: str) -> Path:
        table, season = key.split("/", 1)
        return self.state_dir / table / f"{season}.json"

    def load(self) -> Manifest:
        if self.state_dir.exists():
            for path in self.state_dir.glob("*/*.json"):
                self.entries[f"{path.parent.name}/{path.stem}"] = json.loads(path.read_text(encoding="utf-8"))
        return self

    def get(self, key: str) -> dict | None:
        return self.entries.get(key)

    def record(self, results: Iterable[IngestResult]) -> None:
        self.meta_dir.mkdir(parents=True, exist_ok=True)
        with self._lock, open(self.log_path, "a", encoding="utf-8") as fh:
            for r in results:
                fh.write(json.dumps(r.to_dict()) + "\n")
                if r.status == "ingested":
                    entry = {
                        "sha256": r.sha256,
                        "rows": r.rows,
                        "schema_version": r.schema_version,
                        "output_path": r.output_path,
                        "batch_id": r.batch_id,
                        "ingested_at": r.ingested_at,
                        "source_path": r.source_path,
                    }
                    self.entries[r.key] = entry
                    _atomic_write_text(self._entry_path(r.key), json.dumps(entry, indent=2, sort_keys=True))


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


# ------------------------------------------------------------------------- discovery
def discover_sources(
    settings: Settings,
    contracts: ContractSet,
    seasons: set[int] | None = None,
    tables: set[str] | None = None,
    batch_id: str = "",
) -> tuple[list[SourceFile], list[IngestResult]]:
    """Find raw files for every contract. Returns (files, missing-required-file results)."""
    raw = settings.raw_dir
    if not raw.is_dir():
        raise FileNotFoundError(f"Raw data directory not found: {raw} (set VCT_RAW_DIR)")

    season_dirs = sorted(
        (int(m.group(1)), p) for p in raw.iterdir() if p.is_dir() and (m := SEASON_DIR_RE.match(p.name))
    )
    if not season_dirs:
        raise FileNotFoundError(
            f"No vct_<year> folders found in {raw}. Point VCT_RAW_DIR at the folder that "
            "contains vct_2021 ... vct_2026 from the Kaggle download."
        )

    files: list[SourceFile] = []
    missing: list[IngestResult] = []
    for season, season_dir in season_dirs:
        if seasons and season not in seasons:
            continue
        for contract in contracts.season_tables():
            if tables and contract.name not in tables:
                continue
            path = season_dir / contract.path
            if path.is_file():
                files.append(SourceFile(contract.name, season, path, contract))
            elif contract.required:
                missing.append(
                    IngestResult(
                        table=contract.name,
                        season=season,
                        source_path=str(path),
                        status="missing",
                        batch_id=batch_id,
                        error=f"Required source file not found: {path}",
                    )
                )

    ref_dir = settings.reference_raw_dir
    for contract in contracts.reference_tables():
        if tables and contract.name not in tables:
            continue
        path = ref_dir / contract.path
        if path.is_file():
            files.append(SourceFile(contract.name, None, path, contract))
        elif contract.required:
            missing.append(
                IngestResult(
                    table=contract.name,
                    season=None,
                    source_path=str(path),
                    status="missing",
                    batch_id=batch_id,
                    error=f"Required reference file not found: {path}",
                )
            )
    return files, missing


# ------------------------------------------------------------------------- conversion
def file_sha256(path: Path, chunk_size: int = 8 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(chunk_size):
            digest.update(block)
    return digest.hexdigest()


def bronze_output_path(settings: Settings, table: str, season: int | None) -> Path:
    base = settings.bronze_dir / table
    return (base / f"season={season}" / "data.parquet") if season is not None else base / "data.parquet"


def _convert_csv_to_parquet(
    src: SourceFile,
    out_path: Path,
    header: list[str],
    version: str,
    dialect: CsvDialect,
    batch_id: str,
    ingested_at: datetime,
    quarantine_path: Path,
) -> tuple[int, int]:
    """Stream the CSV into Parquet. Returns (rows_written, rows_rejected)."""
    column_names = [to_snake(c) for c in header]
    rejected: list[dict] = []
    rejected_count = 0
    lock = threading.Lock()

    def on_invalid_row(row: pacsv.InvalidRow) -> str:
        nonlocal rejected_count
        with lock:
            rejected_count += 1
            if len(rejected) < MAX_QUARANTINED_ROWS_STORED:
                rejected.append(
                    {
                        "line_number": row.number,
                        "expected_columns": row.expected_columns,
                        "actual_columns": row.actual_columns,
                        "text": row.text,
                    }
                )
        return "skip"

    read_options = pacsv.ReadOptions(
        column_names=column_names,
        skip_rows=1,
        block_size=16 << 20,
        encoding=dialect.encoding,
    )
    parse_options = pacsv.ParseOptions(
        delimiter=dialect.delimiter,
        quote_char=dialect.quote_char,
        double_quote=True,
        newlines_in_values=dialect.newlines_in_values,
        invalid_row_handler=on_invalid_row,
    )
    convert_options = pacsv.ConvertOptions(
        column_types={c: pa.string() for c in column_names},
        strings_can_be_null=True,
        quoted_strings_can_be_null=True,
        null_values=[""],
    )
    schema = pa.schema([pa.field(c, pa.string()) for c in column_names] + LINEAGE_FIELDS)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(out_path.name + f".{uuid.uuid4().hex[:8]}.tmp")
    source_file = src.path.name if src.season is None else f"vct_{src.season}/{src.contract.path}"
    season_scalar = pa.scalar(src.season, pa.int16())
    rows = 0
    try:
        reader = pacsv.open_csv(src.path, read_options, parse_options, convert_options)
        with pq.ParquetWriter(tmp_path, schema, compression="zstd") as writer:
            for batch in reader:
                n = batch.num_rows
                if n == 0:
                    continue
                lineage = [
                    pa.repeat(season_scalar, n),
                    pa.repeat(pa.scalar(source_file, pa.string()), n),
                    # 1-based line number of the data row, excluding the header.
                    pa.array(range(rows + 1, rows + n + 1), pa.int64()),
                    pa.repeat(pa.scalar(version, pa.string()), n),
                    pa.repeat(pa.scalar(batch_id, pa.string()), n),
                    pa.repeat(pa.scalar(ingested_at, pa.timestamp("us", tz="UTC")), n),
                ]
                writer.write_batch(pa.RecordBatch.from_arrays(batch.columns + lineage, schema=schema))
                rows += n
        os.replace(tmp_path, out_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    if rejected:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        with open(quarantine_path, "w", encoding="utf-8") as fh:
            for r in rejected:
                fh.write(json.dumps(r) + "\n")
    else:
        quarantine_path.unlink(missing_ok=True)
    return rows, rejected_count


def ingest_file(
    src: SourceFile,
    settings: Settings,
    dialect: CsvDialect,
    batch_id: str,
    manifest: Manifest,
    force: bool = False,
) -> IngestResult:
    t0 = time.perf_counter()
    result = IngestResult(
        table=src.table, season=src.season, source_path=str(src.path), status="failed", batch_id=batch_id
    )
    try:
        result.source_bytes = src.path.stat().st_size
        header = read_header(src.path, dialect)
        if not header:
            raise IngestError(f"{src.path} is empty (no header row)")
        result.schema_version = src.contract.match_version(header, src.path)
        result.sha256 = file_sha256(src.path)

        out_path = bronze_output_path(settings, src.table, src.season)
        previous = manifest.get(src.key)
        result.previous_rows = previous.get("rows") if previous else None
        if not force and previous and previous.get("sha256") == result.sha256 and out_path.exists():
            result.status = "skipped_unchanged"
            result.rows = previous.get("rows")
            result.output_path = str(out_path)
            return result

        ingested_at = datetime.now(UTC)
        quarantine = (
            settings.quarantine_dir
            / src.table
            / (f"season={src.season}" if src.season is not None else "all")
            / "rejected_rows.jsonl"
        )
        rows, rejected = _convert_csv_to_parquet(
            src, out_path, header, result.schema_version, dialect, batch_id, ingested_at, quarantine
        )
        total = rows + rejected
        if total and rejected / total > dialect.max_rejected_row_fraction:
            out_path.unlink(missing_ok=True)
            raise IngestError(
                f"{rejected} of {total} rows rejected ({rejected / total:.2%}), above the "
                f"{dialect.max_rejected_row_fraction:.2%} limit; see {quarantine}"
            )
        result.rows, result.rejected_rows = rows, rejected
        result.output_path = str(out_path)
        result.ingested_at = ingested_at.isoformat()
        result.status = "ingested"
    except SchemaDriftError as exc:
        result.error = str(exc)
        log.error("contract violation: %s", exc)
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"
        log.exception("failed to ingest %s", src.path)
    finally:
        result.duration_s = round(time.perf_counter() - t0, 3)
    return result


def run_ingest(
    settings: Settings,
    seasons: set[int] | None = None,
    tables: set[str] | None = None,
    force: bool = False,
    max_workers: int = 4,
    batch_id: str | None = None,
) -> list[IngestResult]:
    """Ingest every discovered source file. Never raises for a single bad file; inspect statuses.

    batch_id groups results in the ingest log. An orchestrator passes its run id so that
    parallel tasks of one run form one batch for the quality gate and report.
    """
    contracts = load_contracts(settings.contracts_path)
    batch_id = batch_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    manifest = Manifest(settings.meta_dir).load()
    files, missing = discover_sources(settings, contracts, seasons, tables, batch_id)
    log.info("batch %s: %d source files discovered, %d required files missing", batch_id, len(files), len(missing))

    # Largest files first, so the thread pool is not left waiting on one big straggler.
    files.sort(key=lambda f: f.path.stat().st_size, reverse=True)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        results = list(
            pool.map(lambda f: ingest_file(f, settings, contracts.dialect, batch_id, manifest, force), files)
        )
    results.extend(missing)
    results.sort(key=lambda r: (r.table, r.season or 0))
    manifest.record(results)

    counts: dict[str, int] = {}
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
    log.info("batch %s finished: %s", batch_id, counts)
    return results
