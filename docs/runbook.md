# Runbook

What to do when the pipeline stops or warns. The DQ report (`reports/dq_report.md`) names
the failing check; find it below.

## Bronze gate failures (run stopped before dbt)

**`schema_contract` FAIL: "Schema drift in <table>"**
The source added, removed or renamed columns. The error lists unexpected and missing
columns against the closest known version.
1. Look at the new header and decide whether the change is intended upstream.
2. Add it as a new version under the table in `config/contracts.yml`.
3. If the staging model selects a renamed or removed column, update it (use
   `_schema_version` to branch) and add a fixture case in `src/vct_pipeline/fixtures.py`.
4. Re-run: `vct run`. The drifted file is re-ingested because it never recorded a success.

**`required_file_present` FAIL**
A season folder is missing a file. Check the download. If the table genuinely stopped
existing upstream, set `required: false` in the contract.

**`file_ingested` FAIL: "rows rejected"**
More than 0.1% of rows had the wrong column count. The rejected rows are in
`lake/quarantine/<table>/season=<yyyy>/rejected_rows.jsonl`. Usually an unquoted delimiter
upstream; fix the dialect in the contract or report it upstream.

**`key_columns_not_null` FAIL (more than 1% of rows)**
Rows without their identifying columns cannot be joined. A fraction under 1% only warns;
above that, something structural broke upstream.

## Warnings worth reading

**`volume_change` WARN**
A re-exported file shrank by more than 5% or changed by more than 50%. Past seasons should
not shrink; compare `previous_rows` with `rows` in the report before trusting the new data.

**`source_export_age` / `latest_season_present` WARN**
The raw export is older than `VCT_SOURCE_MAX_AGE_DAYS` (default 30) or the newest season
folder is behind the calendar year. Download the latest dataset.

**`dim_agents` role WARN**
A new agent appeared. Add a row to `dbt/seeds/agent_roles.csv` with the agent's role and
release year, then `vct transform`.

**`fct_matches_winner_matches_result_text` WARN**
The score-derived winner disagrees with the source's "X won" text. Usually a sponsor
rename. If a team is systematically mislabelled (as NRG was), add an entry to
`vars.team_name_corrections` in `dbt/dbt_project.yml` with evidence, and check
`monitoring.mon_entity_corrections` after the next run.

## Warehouse failures (gold not published)

**`slo_side_inference_accuracy` FAIL**
Inferred sides disagree with player loadouts. Either round outcomes changed meaning
upstream (check the `method` values in `stg_vct__round_outcomes`) or round numbering
broke. Do not publish map-balance results until resolved.

**`slo_player_totals_match_vlr` / `slo_series_rollup_reconciles` FAIL**
Our aggregates disagree with the source's own aggregates. Query the failing rows in the
`dq_audit` schema (every failing test stores its rows there) and look for duplicated or
missing games.

**`dbt_results_current` FAIL**
dbt did not produce results in this run, usually because it errored before running any
test. Read the dbt output (Airflow `dbt_build` task log, or `lake/_dbt/logs/dbt.log`).
Older results are deliberately not reported as current.

## Operations

| Task | Command |
|---|---|
| Full run | `vct run` |
| Re-ingest everything (e.g. after a contract change) | `vct ingest --force` |
| One season only | `vct ingest --seasons 2026` |
| Rebuild models only | `vct transform` (or `--select fct_games+`) |
| Rebuild the report | `vct dq report` |
| Publish despite warnings | warnings never block; failures do: `vct publish --force` only with a reason |
| Inspect failing rows | open `lake/warehouse/vct.duckdb`, query `dq_audit.<test_name>` |
| Airflow backfill or forced rebuild | trigger `vct_pipeline` with `{"force": true}` |
