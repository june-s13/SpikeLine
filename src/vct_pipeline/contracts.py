"""Source data contracts: which columns each raw file must have, by schema version.

A contract violation (a header that matches no known version) stops that file at the door.
That way upstream drift is a visible, reviewed change instead of nulls appearing in
dashboards weeks later.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

import yaml


def to_snake(name: str) -> str:
    """Normalize a source column name to a SQL-friendly snake_case identifier.

    >>> to_snake("Kill, Assist, Trade, Survive %")
    'kill_assist_trade_survive_pct'
    >>> to_snake("Kills - Deaths (KD)")
    'kills_deaths_kd'
    >>> to_snake("2k")
    'n2k'
    """
    s = name.strip().replace("%", " pct ")
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()
    s = re.sub(r"_+", "_", s)
    if not s:
        raise ValueError(f"Column name {name!r} normalizes to an empty identifier")
    if s[0].isdigit():
        s = f"n{s}"
    return s


class ContractError(Exception):
    """The contracts file itself is invalid."""


class SchemaDriftError(Exception):
    """A source file's header does not match any known schema version."""

    def __init__(self, table: str, path: Path, header: list[str], closest: str, added: list[str], missing: list[str]):
        self.table = table
        self.path = path
        self.header = header
        self.closest_version = closest
        self.added = added
        self.missing = missing
        super().__init__(
            f"Schema drift in {table} ({path}): header matches no known version. "
            f"Closest is {closest}; unexpected columns {added}, missing columns {missing}. "
            "Review the change and add a new version to config/contracts.yml."
        )


@dataclass(frozen=True)
class CsvDialect:
    delimiter: str = ","
    quote_char: str = '"'
    encoding: str = "utf-8"
    newlines_in_values: bool = False
    max_rejected_row_fraction: float = 0.001


@dataclass(frozen=True)
class TableContract:
    name: str
    path: str
    scope: str  # "season" | "reference"
    versions: dict[str, tuple[str, ...]]
    required: bool = True
    description: str = ""

    def match_version(self, header: list[str], source: Path | None = None) -> str:
        """Return the schema version whose columns equal the header (order-insensitive)."""
        cleaned = [h.strip() for h in header]
        if len(set(cleaned)) != len(cleaned):
            dupes = sorted({c for c in cleaned if cleaned.count(c) > 1})
            raise SchemaDriftError(self.name, source or Path(self.path), cleaned, closest="-", added=dupes, missing=[])
        for version, columns in self.versions.items():
            if set(columns) == set(cleaned):
                return version
        # No match: report the version with the smallest symmetric difference.
        closest = min(self.versions, key=lambda v: len(set(self.versions[v]) ^ set(cleaned)))
        expected = self.versions[closest]
        raise SchemaDriftError(
            self.name,
            source or Path(self.path),
            cleaned,
            closest=closest,
            added=[c for c in cleaned if c not in expected],
            missing=[c for c in expected if c not in cleaned],
        )

    def snake_columns(self, version: str) -> list[str]:
        return [to_snake(c) for c in self.versions[version]]


@dataclass(frozen=True)
class ContractSet:
    dialect: CsvDialect
    tables: dict[str, TableContract]

    def season_tables(self) -> list[TableContract]:
        return [t for t in self.tables.values() if t.scope == "season"]

    def reference_tables(self) -> list[TableContract]:
        return [t for t in self.tables.values() if t.scope == "reference"]


def _build_table(name: str, spec: dict, scope: str) -> TableContract:
    if not spec.get("path"):
        raise ContractError(f"Table {name!r} has no path")
    versions = spec.get("versions") or {}
    if not versions:
        raise ContractError(f"Table {name!r} declares no schema versions")
    parsed: dict[str, tuple[str, ...]] = {}
    for version, columns in versions.items():
        cols = tuple(str(c).strip() for c in columns)
        snake = [to_snake(c) for c in cols]
        collisions = sorted({s for s in snake if snake.count(s) > 1})
        if collisions:
            raise ContractError(
                f"Table {name!r} version {version!r}: columns collide after snake_case normalization: {collisions}"
            )
        parsed[str(version)] = cols
    return TableContract(
        name=name,
        path=spec["path"],
        scope=scope,
        versions=parsed,
        required=bool(spec.get("required", True)),
        description=str(spec.get("description", "")).strip(),
    )


def load_contracts(path: Path) -> ContractSet:
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    dialect = CsvDialect(**(raw.get("dialect") or {}))
    tables: dict[str, TableContract] = {}
    for scope_key, scope in (("season_tables", "season"), ("reference_tables", "reference")):
        for name, spec in (raw.get(scope_key) or {}).items():
            if name in tables:
                raise ContractError(f"Table {name!r} is declared twice")
            tables[name] = _build_table(name, spec or {}, scope)
    if not tables:
        raise ContractError(f"No tables declared in {path}")
    return ContractSet(dialect=dialect, tables=tables)


def read_header(path: Path, dialect: CsvDialect) -> list[str]:
    """Read only the header row. utf-8-sig strips a byte-order mark if one is present."""
    encoding = "utf-8-sig" if dialect.encoding.lower().replace("_", "-") in {"utf-8", "utf8"} else dialect.encoding
    with open(path, newline="", encoding=encoding) as fh:
        reader = csv.reader(fh, delimiter=dialect.delimiter, quotechar=dialect.quote_char)
        try:
            return next(reader)
        except StopIteration:
            return []
