from pathlib import Path

import pytest

from vct_pipeline.config import PROJECT_ROOT
from vct_pipeline.contracts import (
    ContractError,
    SchemaDriftError,
    TableContract,
    load_contracts,
    read_header,
    to_snake,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Kill, Assist, Trade, Survive %", "kill_assist_trade_survive_pct"),
        ("Kills - Deaths (KD)", "kills_deaths_kd"),
        ("Kills:Deaths", "kills_deaths"),
        ("Clutches (won/played)", "clutches_won_played"),
        ("2k", "n2k"),
        ("1v5", "n1v5"),
        ("  Team A Score ", "team_a_score"),
    ],
)
def test_to_snake(raw: str, expected: str) -> None:
    assert to_snake(raw) == expected


def test_to_snake_rejects_empty() -> None:
    with pytest.raises(ValueError):
        to_snake("( - )")


def test_project_contracts_load_and_have_no_collisions() -> None:
    contracts = load_contracts(PROJECT_ROOT / "config" / "contracts.yml")
    assert "overview" in contracts.tables
    assert contracts.dialect.quote_char == '"'
    # schema drift that really happened upstream is captured as versions
    assert set(contracts.tables["teams_picked_agents"].versions) == {"v1", "v2"}
    assert set(contracts.tables["players_stats"].versions) == {"v1", "v2", "v3"}
    assert not contracts.tables["player_loadouts"].required


def _contract() -> TableContract:
    return TableContract(name="t", path="t.csv", scope="season", versions={"v1": ("A", "B"), "v2": ("A", "B", "C")})


def test_match_version_is_order_insensitive() -> None:
    assert _contract().match_version(["B", "A"]) == "v1"
    assert _contract().match_version(["C", "A", "B"]) == "v2"


def test_match_version_reports_drift_against_closest_version() -> None:
    with pytest.raises(SchemaDriftError) as exc:
        _contract().match_version(["A", "B", "D"])
    assert exc.value.closest_version == "v1"
    assert exc.value.added == ["D"]
    assert exc.value.missing == []


def test_match_version_rejects_duplicate_columns() -> None:
    with pytest.raises(SchemaDriftError):
        _contract().match_version(["A", "A"])


def test_contract_collision_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "contracts.yml"
    path.write_text("season_tables:\n  t:\n    path: t.csv\n    versions:\n      v1: ['Kills %', 'Kills pct']\n")
    with pytest.raises(ContractError, match="collide"):
        load_contracts(path)


def test_read_header_strips_bom(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_bytes("\ufeffPlayer,Player ID\nTenZ,9\n".encode())
    contracts = load_contracts(PROJECT_ROOT / "config" / "contracts.yml")
    assert read_header(path, contracts.dialect) == ["Player", "Player ID"]
