# Architecture

## Overview

```mermaid
flowchart LR
    subgraph sources[Raw sources]
        csv["Kaggle VCT export<br/>vct_2021 … vct_2026, all_ids<br/>136 CSV files · 1.4 GB"]
    end

    subgraph bronze[Bronze]
        ingest["vct ingest<br/>contracts · lineage · incremental"]
        bpq[("Parquet<br/>table/season=YYYY<br/>82 MB")]
        gate{"bronze quality gate"}
    end

    subgraph warehouse["Silver + gold (dbt on DuckDB)"]
        stg["staging<br/>typed, cleaned, corrected"]
        int["intermediate<br/>ID resolution, side inference"]
        core["core marts<br/>star schema"]
        ana["analytics marts<br/>game health"]
        mon["monitoring<br/>DQ SLO tables"]
    end

    subgraph serve[Serving]
        report["DQ report<br/>md + json + history"]
        publish{"publish gate"}
        gold[("gold Parquet<br/>28 tables")]
        dash["Streamlit dashboard"]
    end

    subgraph stream[Streaming demo]
        prod["replay producer"]
        kafka[["Kafka topic<br/>vct.round-events"]]
        cons["live scoreboard consumer"]
        live[("live snapshots")]
    end

    csv --> ingest --> bpq --> gate --> stg --> int --> core --> ana
    core --> mon
    int --> mon
    mon --> report --> publish --> gold --> dash
    gold --> prod --> kafka --> cons --> live --> dash

    airflow(["Airflow 3 DAG<br/>weekly + change detection"]) -.orchestrates.-> ingest
    airflow -.-> stg
    airflow -.-> publish
```

The same code runs three ways: the `vct` CLI on a laptop, the Airflow DAG, and the CI
pipeline on synthetic data. The DAG's tasks call the same Python functions as the CLI, so
there is one code path to test.

## Layers

| Layer | Where | What it guarantees |
|---|---|---|
| Raw | `vct_YYYY/`, `all_ids/` | Untouched source files. Never modified. |
| Bronze | `lake/bronze/<table>/season=<yyyy>/data.parquet` | Every source row, every value as text, column names in snake_case, plus lineage (`_season`, `_source_file`, `_source_row_number`, `_schema_version`, `_batch_id`, `_ingested_at`). Only files that pass their schema contract. |
| Staging (silver) | `staging.*` views | Typed values, trimmed names, conformed categories, exact duplicates removed within each source file, reviewed entity corrections applied. Source grain unchanged. |
| Intermediate | `intermediate.*` | Entity resolution (match, game, player and team IDs), round outcomes, inferred sides. |
| Core marts (gold) | `core.*` | Star schema: 6 dimensions and 9 facts, each with a declared grain and tests. |
| Analytics marts | `analytics.*` | Aggregates for game-health questions, with numerators and denominators kept. |
| Monitoring | `monitoring.*` | Data quality as tables: resolution rates, reconciliations, completeness, corrections. |
| Published gold | `lake/gold/<schema>/<table>.parquet` | A copy of the marts, written only when the DQ report has no failures. |

## Design decisions

**DuckDB and Parquet instead of Spark.** The data is 10.6 million rows (1.4 GB of CSV).
A distributed engine would add cluster overhead without speeding anything up: the whole
pipeline runs in about 50 seconds on 2 CPUs. Every storage boundary is Parquet and every
transformation is dbt SQL, so moving to Spark or Databricks (bronze) and BigQuery or
Snowflake (dbt adapter) changes configuration, not models. See
[cloud_deployment.md](cloud_deployment.md).

**Bronze keeps everything as text.** Typing and cleaning are business rules, so they live
in dbt where they are versioned, tested and documented. Bronze stays a faithful, replayable
copy of the source; a cleaning bug is fixed by rebuilding silver, not by re-ingesting.

**Explicit schema contracts with versions.** The source changed shape in 2023
(`teams_picked_agents` went from per-agent aggregates to per-game compositions;
`players_stats` has three variants). Each variant is a named version in
`config/contracts.yml`. A header that matches no version stops that file instead of
drifting silently into the warehouse.

**Explicit CSV dialect.** DuckDB's CSV sniffer guessed "no quoting" for
`win_loss_methods_round_number.csv` (2021) because the first quoted field
(`"Stay Small, Stay Second"`) is on line 426,380, then failed on that line. The dialect is
declared in the contract instead of guessed.

**Incremental by content hash, with partition-scoped state.** Unchanged files are
skipped, so a run with no new data finishes in seconds. Ingestion state is one small file
per table and season, so seasons can be ingested in parallel (as Airflow mapped tasks)
without a lost-update race on a shared manifest.

**Atomic writes everywhere.** Bronze partitions, gold files, reports and snapshots are
written to a temporary file and renamed, so readers never see a half-written file.

**Resolve IDs, don't guess them.** Scoreboards carry player handles, not IDs, and handles
are not unique (259 handles map to several IDs in 2021). Ambiguous handles stay unresolved
(`player_id_status = 'ambiguous'`) instead of being matched to the wrong person; resolution
rates are monitored per season.

**Corrections are reviewed config, not ad-hoc fixes.** Known source defects are fixed
through a registry (`vars.team_name_corrections` in `dbt_project.yml`) that requires
evidence, is applied in one place, and is counted in `monitoring.mon_entity_corrections`.

**Infer, then validate against ground truth.** The source's attack/defense round split is
unreliable, so sides are inferred from how rounds ended and checked against a third source
(player loadouts): 100% agreement on 62,078 team-rounds. See
[data_quality.md](data_quality.md#the-attackdefense-split-is-wrong-in-about-half-of-all-games).

**dbt runs as a subprocess, with artifacts scoped to the lake.** dbt's DuckDB connection
then never collides with publishing, test results from one environment are never read as
another's, and the DQ report rejects dbt results older than the current run. That last
check exists because the Airflow DAG once published on stale results; see the runbook.

**Publishing is gated and decoupled.** Consumers read Parquet in `lake/gold`, not the
DuckDB file. DuckDB allows a single writer, so a dashboard holding the warehouse open would
block the next run, and consumers should never see a build that failed its checks.

## Orchestration (Airflow 3)

```
detect_changes ──► list_seasons ──► ingest_season[ ] (mapped, ≤3 in parallel) ─┐
               └─► ingest_reference ─────────────────────────────────────────────┤
                                                                   bronze_quality_gate
                                                                                   ▼
                                                          dbt_build ──► dbt_source_freshness
                                                                                   ▼
                                                         dq_report (trigger_rule=all_done)
                                                                                   ▼
                                                  quality_allows_publish ──► publish_gold ──► Asset("vct://gold")
```

* **Weekly schedule** (Mondays 09:00 UTC), `catchup=False`, `max_active_runs=1`, retries
  with exponential backoff.
* **Change detection** short-circuits the run after one task when no source file changed:
  about 4 seconds instead of a full rebuild. `params.force` overrides it.
* **The DQ report always runs** (`all_done`), so a failed run still records why.
* **`publish_gold` emits an Asset**, so downstream DAGs can be scheduled on fresh gold
  data instead of on a clock.
* Tested two ways: a DagBag import test in CI, and full `airflow dags test` runs on
  synthetic data during development (every task succeeds; a second run with unchanged
  inputs stops after `detect_changes`).

## Streaming (Kafka)

Historical games are replayed as a live event stream to show the streaming side of the
role: keyed partitioning, idempotent producers, at-least-once consumers with idempotent
state. See [streaming.md](streaming.md).

## What changes at 100x scale

| Concern | Now | At scale |
|---|---|---|
| Bronze compute | pyarrow streaming, threads | Spark / Databricks jobs per partition |
| Table format | Parquet files plus a manifest | Apache Iceberg or Delta (ACID, time travel, schema evolution) |
| Warehouse | DuckDB file | BigQuery / Snowflake / Databricks SQL (dbt adapter swap) |
| Orchestration | Airflow standalone | Managed Airflow (MWAA / Cloud Composer) or Airflow on Kubernetes |
| dbt execution | one task | one task per model or layer (e.g. Cosmos), parallel on a multi-writer warehouse |
| Streaming | single-broker Kafka, JSON | managed Kafka (MSK / Confluent), Avro or Protobuf with a schema registry |
| DQ history | JSONL file | a table in the warehouse, with alerting on SLO breaches |
