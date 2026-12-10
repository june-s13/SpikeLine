"""Build the committed real-data sample (data/sample/) from the full Kaggle download.

Keeps every row of the chosen tournaments in every file, so the sample has the same
layout, schemas and quirks as the full dataset, at a size that fits in Git.

    python scripts/make_sample.py --raw ".." --out data/sample

Data: "Valorant Champion Tour 2021-2026 Data" by ryanluong1 on Kaggle, scraped from
vlr.gg. See data/README.md for credit.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

# One legacy-schema event and one modern-schema event.
TOURNAMENTS = {
    2022: "Valorant Champions 2022",
    2026: "Valorant Champions 2026",
}


def filter_csv(src: Path, dst: Path, keep) -> int:
    with open(src, newline="", encoding="utf-8") as fin:
        reader = csv.reader(fin)
        header = next(reader)
        rows = [r for r in reader if keep(header, r)]
    dst.parent.mkdir(parents=True, exist_ok=True)
    with open(dst, "w", newline="", encoding="utf-8") as fout:
        writer = csv.writer(fout, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    return len(rows)


def by_tournament(names: set[str]):
    def keep(header: list[str], row: list[str]) -> bool:
        if "Tournament" not in header:
            return True  # registries without a tournament column are kept whole (they are small)
        return row[header.index("Tournament")] in names

    return keep


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default="..", help="folder with vct_2021 ... and all_ids")
    parser.add_argument("--out", default="data/sample")
    args = parser.parse_args()
    raw, out = Path(args.raw), Path(args.out)

    for season, tournament in TOURNAMENTS.items():
        for src in sorted((raw / f"vct_{season}").rglob("*.csv")):
            n = filter_csv(src, out / src.relative_to(raw), by_tournament({tournament}))
            print(f"{src.relative_to(raw)}: {n} rows")
    for src in sorted((raw / "all_ids").glob("*.csv")):
        n = filter_csv(src, out / "all_ids" / src.name, by_tournament(set(TOURNAMENTS.values())))
        print(f"all_ids/{src.name}: {n} rows")


if __name__ == "__main__":
    main()
