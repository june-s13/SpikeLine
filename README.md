# SpikeLine

[![ci](https://github.com/june-s13/SpikeLine/actions/workflows/ci.yml/badge.svg)](https://github.com/june-s13/SpikeLine/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**Data pipeline & analytics for VCT 2021-2026 built via dbt, DuckDB, Airflow, Kafka, Streamlit.**

![SpikeLine dashboard: 2026 overview and share of maps going to overtime by season](docs/images/dashboard.png)

A production-style data pipeline for six seasons of Valorant Champions Tour data
(2021-2026, 10.6M rows). Raw CSVs go through contract-checked ingestion to a tested dbt
star schema and **competitive game-health** marts: map side balance, agent meta diversity,
economy upsets and map-veto advantage. A data quality framework found, and corrects, real
defects in the source. Airflow orchestrates the pipeline, a Kafka demo streams replayed
matches, and a dashboard reads the published gold layer.

**Stack:** Python 3.11+, DuckDB, Parquet, dbt (dbt-duckdb), Airflow 3, Kafka 4 (KRaft),
Streamlit, Docker Compose, GitHub Actions.

## What the data quality work found

Profiling and the checks built from it surfaced problems that would silently corrupt
analysis built on this dataset:

* **The dataset's attack/defense split is wrong in about half of all games.** Checked
  against the side every player actually played (player loadouts), the source's per-team
  attacker/defender columns agree only **52.2%** of the time: no better than chance.
  Sides inferred from how rounds ended agree **100%** (62,078 of 62,078 team-rounds).
  Because the source's errors are random swaps, they pull every map toward 50%: in 2025 the
  real attack round-win rate ranges from **45.7% to 56.8%** across maps, while the raw
  columns say 48.1% to 52.0%. The raw data hides map imbalance.
* **NRG is labelled "Mega Minors" from 2023 on**, a different team that only exists in
  2021, in 102 series and 5,445 player rows. The pipeline corrects it (NRG keeps its own
  team ID in every season), and a blocking test now checks that every team column names a
  team from the series' own name, so a mislabel like this fails the build instead of
  shipping.
* **1,664 Bo1 series report a round score (13-7) as the series score.**
* **`rounds_kills.csv` is a highlights table, not a kill feed:** clutches are listed twice
  and single kills are missing, so counting its rows as kills is wrong.
* **The schema broke in 2023** (three versions of `players_stats`, a change of grain in
  `teams_picked_agents`), and buy-type labels changed taxonomy and thresholds.
* **CSV auto-detection fails:** the first quoted value in one 2021 file is on line 426,380.

![Attack round-win rate per map, 2026: the source's columns versus the validated values](docs/images/source_vs_inferred_2026.png)

Every finding is handled in the pipeline, covered by a test or monitor, and reproduced in
the synthetic CI data. Details and numbers: [docs/data_quality.md](docs/data_quality.md);
the latest report on the real data: [docs/dq_report_real_data.md](docs/dq_report_real_data.md).

## Game health findings (Champions, Masters and VCT leagues)

![Attack round-win rate vs 50% per map, 2026, top-tier events](docs/images/map_balance_2026.png)

| Question | Answer |
|---|---|
| Are maps balanced between attack and defense? | Not all: in 2026 Fracture is 54.1% attack-sided and Ascent 46.9% (defense-sided). |
| How often does an eco beat a full buy? | 18-21% of rounds per season (2023-2026). |
| Does picking a map help? | The picking team wins 51-54% of its picks (2023-2026). |
| Is the agent meta diverse? | Effective number of agents per tournament: 13.8 (2023), 16.9 (2025), 15.8 (2026). |

## Architecture

```mermaid
flowchart LR
    raw["Raw CSVs<br/>136 files"] --> ingest["Ingest<br/>contracts · lineage<br/>incremental"]
    ingest --> bronze[("Bronze<br/>Parquet")]
    bronze --> gate{"Bronze<br/>DQ gate"}
    gate --> dbt["dbt on DuckDB<br/>staging → intermediate<br/>→ star schema + marts"]
    dbt --> dq["DQ report<br/>106 dbt tests + bronze checks"]
    dq --> pub{"Publish<br/>gate"}
    pub --> gold[("Gold<br/>Parquet")]
    gold --> dash["Dashboard"]
    gold --> kafka[["Kafka replay"]] --> live["Live scoreboard"] --> dash
```

Medallion layers, contract-first ingestion, quality gates before transformation and before
publishing, and one code path shared by the CLI, Airflow and CI.
Details: [docs/architecture.md](docs/architecture.md).

| | |
|---|---|
| Ingestion | 136 files, 1.4 GB CSV → 82 MB Parquet in about 7 s; incremental by content hash; malformed rows quarantined |
| Warehouse | 51 dbt models: 16 staging, 7 intermediate, 6 dimensions, 9 facts, 6 analytics marts, 7 monitoring |
| Quality | 304 checks per run: 106 dbt tests plus the bronze gate, including 8 SLOs, 3 of them against independent sources |
| End to end | about 50 s from raw CSV to published gold on 2 CPUs |

## Quickstart

The project expects to sit next to the Kaggle folders, so `vct_2021 … vct_2026` and
`all_ids` are found in the parent folder by default (override with `VCT_RAW_DIR`).

```
Valorant Champion Tour 2021-2026 Data/
├── vct_2021/ … vct_2026/
├── all_ids/
└── vct-data-platform/      ← this repository
```

**Windows (PowerShell)**

```powershell
cd vct-data-platform
.\scripts\quickstart.ps1          # venv, install, full pipeline, then opens the dashboard
```

or step by step:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,dashboard]"
vct run                           # ingest -> quality gate -> dbt build -> DQ report -> publish
streamlit run dashboard/app.py    # http://localhost:8501
```

**macOS / Linux**

```bash
make setup && make pipeline && make dashboard
```

**Docker**

```bash
docker compose --profile batch run --rm pipeline            # one full pipeline run
docker compose up -d dashboard                              # http://localhost:8501
docker compose --profile orchestration up -d airflow        # http://localhost:8080
docker compose --profile streaming up -d                    # Kafka + producer + consumer
```

No download needed to try it: `vct --raw-dir data/sample run` runs the whole pipeline on the
committed real-data sample (Valorant Champions 2022 and 2026; see [data/README.md](data/README.md)).
`vct fixtures --out DIR` also writes synthetic data with the same layout and quirks.

## CLI

| Command | What it does |
|---|---|
| `vct ingest [--seasons 2026] [--force]` | Raw CSV → bronze Parquet with contract checks and lineage |
| `vct dq bronze` | Bronze quality gate |
| `vct transform [--select …]` | `dbt build` (models + tests) |
| `vct freshness` | dbt source freshness |
| `vct dq report` | Unified DQ report (`reports/dq_report.md`) |
| `vct publish` | Export marts to `lake/gold` (refused if the DQ report failed) |
| `vct run` | All of the above, in order, stopping at the first failed gate |
| `vct docs` | dbt docs site + [docs/data_dictionary.md](docs/data_dictionary.md) |
| `vct stream produce / consume` | Kafka (or JSONL) replay and live scoreboard |
| `vct fixtures --out DIR` | Synthetic raw data for tests and demos |

## Project layout

```
config/contracts.yml          source schema contracts (versioned) and CSV dialect
src/vct_pipeline/
  ingest.py                   bronze ingestion: contracts, lineage, quarantine, incremental state
  quality/                    bronze gate, dbt result collection, DQ report and history
  transform.py publish.py     dbt runner; gated gold publishing
  streaming/                  event model, Kafka producer, idempotent consumer
  fixtures.py                 synthetic dataset generator (reproduces every known defect)
  cli.py docs.py              `vct` CLI; data dictionary generator
dbt/
  models/staging/             one model per source table: typing, cleaning, corrections
  models/intermediate/        ID resolution, round results, side inference
  models/marts/core/          star schema
  models/marts/analytics/     game-health marts
  models/monitoring/          DQ as tables (resolution, reconciliation, completeness)
  macros/ seeds/ tests/       cleaning and classification macros, agent roles, singular tests
dags/vct_pipeline_dag.py      Airflow 3 DAG
dashboard/                    Streamlit app and chart builders
docker/ docker-compose.yml    images and the local stack (Airflow, Kafka, dashboard)
tests/                        unit, integration (full pipeline on synthetic data), DAG tests
docs/                         architecture, data model, data quality, streaming, cloud, runbook
```

## Testing and CI

```bash
pytest                       # unit tests + end-to-end runs on synthetic data and the real sample
pytest tests/dags            # DAG integrity (needs Airflow installed)
ruff check . && ruff format --check .
```

GitHub Actions (`.github/workflows/ci.yml`) runs lint and tests on Python 3.11 and 3.13, the
full pipeline on synthetic data (the DQ report goes into the job summary, and the dbt docs
are uploaded as an artifact), the DAG import test against Airflow 3.4, and both Docker
image builds.

## Skills demonstrated

| Area | Where |
|---|---|
| Raw data → clean, documented, queryable datasets | staging/intermediate/marts in `dbt/`; generated [data dictionary](docs/data_dictionary.md) |
| Relational data modeling | star schema with declared grains, surrogate and natural keys ([data model](docs/data_model.md)) |
| Data validation: accuracy, timeliness, completeness | bronze gate, 106 dbt tests, SLOs, reconciliations against independent sources |
| Pipelines and orchestration | Airflow 3 DAG: change detection, dynamic task mapping, quality gates, Assets |
| Distributed and concurrent processing | parallel ingestion with partition-scoped state; Kafka partitioning and delivery semantics |
| Cloud readiness | Parquet and object-storage layout; [cloud mapping](docs/cloud_deployment.md) |
| Software practice | pytest unit and integration tests, ruff, CI, Docker, pre-commit, runbook |
| Player empathy | metrics chosen for how the game feels to play and watch: map fairness, comeback potential, meta variety |

## Roadmap

* Type-2 history for team and player names
* Iceberg tables and a cloud deployment through Terraform (outline in
  [docs/cloud_deployment.md](docs/cloud_deployment.md))
* Avro with a schema registry for the streaming events
* Model per-player economy from `player_loadouts` (weapon and armor choices by round state)

## License

Code: [MIT](LICENSE). The VCT data is not covered by this license; see the credit below.

## Data and credit

Data: [Valorant Champion Tour 2021-2026 Data](https://www.kaggle.com/datasets/ryanluong1/valorant-champion-tour-2021-2023-data)
by **ryanluong1** on Kaggle, scraped from **[vlr.gg](https://www.vlr.gg)**. Credit to the
dataset author and to vlr.gg; all statistics belong to their original sources.

A real-data sample (two full events, 13 MB) is committed in [data/sample](data/README.md).
The full 1.4 GB download is not, because several files exceed GitHub's 100 MB file limit;
download it from Kaggle to run on all six seasons.

SpikeLine isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot Games or anyone officially involved in producing or managing Riot Games properties. Riot Games, and all associated properties are trademarks or registered trademarks of Riot Games, Inc.
