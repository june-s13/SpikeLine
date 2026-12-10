# Cloud deployment

The project runs locally, but every boundary was chosen to map onto managed cloud
services without rewriting models or pipeline logic.

## Mapping

| Component | Local | AWS | GCP |
|---|---|---|---|
| Raw landing | `vct_YYYY/` folders | S3 `s3://<bucket>/raw/` | GCS `gs://<bucket>/raw/` |
| Bronze / gold storage | `lake/` Parquet | S3 (Iceberg tables via Glue catalog) | GCS (BigLake / Iceberg) |
| Warehouse + dbt | DuckDB + `dbt-duckdb` | Athena (`dbt-athena`) or Redshift | BigQuery (`dbt-bigquery`) |
| Orchestration | Airflow standalone (Docker) | Amazon MWAA | Cloud Composer |
| Streaming | Kafka 4.2 container | Amazon MSK | Confluent Cloud or Managed Kafka |
| Dashboard | Streamlit container | ECS Fargate or App Runner | Cloud Run |
| Secrets | `.env` | Secrets Manager | Secret Manager |
| CI/CD | GitHub Actions | GitHub Actions with OIDC to AWS | GitHub Actions with Workload Identity Federation |

## What changes in the code

1. **Paths become URIs.** `VCT_RAW_DIR` and `VCT_LAKE_DIR` point at object storage.
   pyarrow reads and writes `s3://` and `gs://` directly, so the ingestion code is unchanged
   apart from the filesystem object.
2. **The dbt profile becomes a new target.** Add a `bigquery` or `athena` output to
   `dbt/profiles.yml`. Two macros are DuckDB-specific and would need adapter versions:
   list comprehensions in `stg_vct__player_map_stats` / `stg_vct__team_compositions`, and
   `read_parquet` in the source definitions (replaced by external tables).
3. **Publishing becomes a no-op or a copy.** In a shared warehouse the marts are already
   queryable; `publish` would write gold to object storage for non-SQL consumers.
4. **DQ history moves into the warehouse** as a table, with alerting on SLO breaches.

## Infrastructure as code (outline)

Not implemented in this repository. A Terraform layout would be:

```
infra/
  modules/
    storage/        # buckets for raw, lake, artifacts; lifecycle rules; encryption
    warehouse/      # BigQuery datasets or Glue database and Athena workgroup
    orchestration/  # Composer or MWAA environment, DAG bucket sync
    streaming/      # MSK cluster or Confluent topic, ACLs
    iam/            # least-privilege roles: ingest writer, dbt runner, dashboard reader
  envs/
    dev/  prod/     # per-environment variables and remote state
```

The DAG would then use the cloud's native operators for storage sensors, and dbt would run
per layer once the warehouse allows concurrent writers.
