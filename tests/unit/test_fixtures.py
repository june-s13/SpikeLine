import csv

from vct_pipeline.config import PROJECT_ROOT
from vct_pipeline.contracts import load_contracts
from vct_pipeline.fixtures import generate_fixtures


def test_fixtures_are_deterministic(tmp_path) -> None:
    a = generate_fixtures(tmp_path / "a", seed=3)
    b = generate_fixtures(tmp_path / "b", seed=3)
    files = sorted(p.relative_to(a) for p in a.rglob("*.csv"))
    assert files == sorted(p.relative_to(b) for p in b.rglob("*.csv"))
    assert all((a / f).read_bytes() == (b / f).read_bytes() for f in files)


def test_fixture_headers_satisfy_contracts(synthetic_raw) -> None:
    contracts = load_contracts(PROJECT_ROOT / "config" / "contracts.yml")
    for contract in contracts.tables.values():
        root = synthetic_raw / "all_ids" if contract.scope == "reference" else None
        paths = [root / contract.path] if root else [synthetic_raw / f"vct_{s}" / contract.path for s in (2022, 2024)]
        for path in paths:
            if not path.exists():
                assert not contract.required, f"required fixture missing: {path}"
                continue
            with open(path, newline="", encoding="utf-8") as fh:
                header = next(csv.reader(fh))
            contract.match_version(header, path)  # raises on drift
