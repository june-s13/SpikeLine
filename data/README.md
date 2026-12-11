# Data

## Credit

The VCT data in this repository comes from
**[Valorant Champion Tour 2021-2026 Data](https://www.kaggle.com/datasets/ryanluong1/valorant-champion-tour-2021-2023-data)**
by **ryanluong1** on Kaggle, which was scraped from **[vlr.gg](https://www.vlr.gg)**. All match,
player and team statistics belong to their original sources. Credit to the dataset author
and to vlr.gg; this project only transforms and validates the data.

## What is here

`sample/` holds every row of two complete events, in the dataset's original layout:

| Folder | Event | Schema era |
|---|---|---|
| `sample/vct_2022/` | Valorant Champions 2022 | legacy (2021-2022 file formats) |
| `sample/vct_2026/` | Valorant Champions 2026 | modern (2023+ file formats) |
| `sample/all_ids/` | ID registries for those events | |

About 13 MB and 130,000 rows. It runs out of the box:

```bash
vct --raw-dir data/sample run
```

It is rebuilt from the full download with `python scripts/make_sample.py --raw .. --out data/sample`.

## Why not the full dataset

The full download is 1.4 GB, and several files are larger than GitHub's 100 MB per-file limit
(`kills.csv` is 150 MB, `rounds_kills.csv` 126 MB). Download it from Kaggle and put the
`vct_2021` ... `vct_2026` and `all_ids` folders in one of these places:

- **in this `data/` folder** (next to `sample/`): picked up automatically, and ignored by git;
- **next to the project folder**: the default when `data/` holds no season folders;
- **anywhere else**: point `VCT_RAW_DIR` at that folder.
