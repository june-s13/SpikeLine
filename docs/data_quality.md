# Data quality

## Framework

Quality is checked in two layers and reported as one picture.

| Layer | Runs | Checks | On failure |
|---|---|---|---|
| **Bronze gate** (Python) | after ingestion, before any transformation | files present, schema contract, malformed rows, volume change, source age, latest season, key-column nulls, exact duplicates | the run stops before dbt |
| **Warehouse** (dbt) | during `dbt build` | 106 tests: uniqueness of every grain, relationships, accepted values and ranges, completeness thresholds, cross-fact consistency, reconciliations against independent sources | `error` tests fail the build; `warn` tests are reported |
| **Report** | after both, even if something failed | merges both layers by dimension; snapshots the monitoring tables | `fail` blocks publishing to gold |

Every check carries a **dimension** (completeness, validity, uniqueness, consistency,
accuracy, timeliness) and a **severity**. Results go to `reports/dq_report.md`,
`reports/dq_report.json` and an append-only history (`lake/_meta/dq_history.jsonl`) that
the dashboard charts over time.

Latest full run on the real data: **304 checks: 288 pass, 16 warn, 0 fail.** Every warning
corresponds to a documented source issue below.

## Service level objectives

These are the error-severity monitors that decide whether gold gets published.

| SLO | Threshold | Latest |
|---|---|---|
| Scored maps resolved to a game ID | ≥ 99% per season | 99.5-100% |
| Series resolved to a match ID | ≥ 98% per season | 99.0-100% |
| Player rows resolved to a player ID | ≥ 90% per season | 93.8% (2021) to 100% (2023+) |
| Inferred sides vs ground truth (player loadouts) | ≥ 99% | **100%** (62,078 team-rounds) |
| Per-map kills sum to the source's series rollup | ≥ 99% per season | 99.8-100% |
| Our player totals match vlr.gg's aggregates | ≥ 98% per season | 98.95-100% |
| Round-level and map-level scores agree | ≥ 99% per season | 99.7-100% |

## What profiling found in the source

Each finding is handled in the pipeline, covered by a test or monitor, and reproduced in
the synthetic CI fixtures so the handling path runs on every commit.

### The attack/defense split is wrong in about half of all games

`maps_scores.csv` reports each team's rounds won on attack and on defense. Side inference
(from how rounds ended: a detonation means the winner attacked; a defuse or time-out means
the winner defended) disagreed with it in about half of all games, always as an exact swap.
To decide which was right, both were compared with a third source, the per-player side
recorded in `player_loadouts.csv` (2023+):

| Comparison | Agreement |
|---|---|
| Inferred sides vs player loadouts | **62,078 / 62,078 team-rounds (100%)** |
| Source split vs player loadouts | 1,563 / 2,996 team-games (52.2%) |
| Source split vs inferred split (all seasons) | 28,860 / 55,528 team-games (52.0%) |

The scraper's own `maps_stats.csv` attack win percentages also agree with the inferred split
(96-98% of tournament-map pairs from 2023) and not with the per-team columns (4-12%), so
the defect is specific to the per-team columns. Because the swap is random, it pulls every
map toward 50%: in 2025 the inferred attack round-win rate ranges from 45.7% to 56.8% across
maps, while the source split says 48.1% to 52.0%. **Any map-balance analysis built on the
raw columns would conclude that every map is balanced.**

Handling: facts carry the inferred split as the primary columns and the source values as
`*_reported`; `monitoring.mon_side_validation` and `mon_map_balance_reconciliation` track
both on every run.

### NRG is labelled "Mega Minors" from 2023

In every team column (scores, scoreboards, economy, compositions) NRG appears as
"Mega Minors", while match names and result text say "NRG". Mega Minors is a different team
(vlr.gg 3788) that only appears in 2021, so ID resolution would credit NRG's results to the
wrong team. Found by the test that compares the score-derived winner with the "X won" text.
Fixed through the reviewed correction registry: 102 series rows and 5,445 scoreboard rows
(2023-2026). A blocking accuracy test (`fct_matches_team_labels_match_series_name`) now
requires every team column to name a team from the series' own match name. It passes on
all 25,890 team slots with the correction, and fails on exactly the 102 NRG series without
it, so a future mislabel of this kind stops the build.

### Bo1 series scores are recorded in rounds

1,664 single-map series (1,609 in 2021, 55 in 2022) report the round score (e.g. 13-7) as
the series score. A map count above 3 is impossible, so these are normalized to 1-0 and
marked `series_score_unit = 'rounds'`, with the raw values kept.

### `rounds_kills.csv` is a highlights table, not a kill feed

It lists only multi-kills and clutches, and a clutch's kills appear twice ('3k' and '1v3').
For one player and map: 24 kills on the scoreboard, 21 rows here. Modeled as
`fct_round_highlights` with clutches counted as distinct rounds.

### The 2023 schema break

`teams_picked_agents.csv` changed grain (per-agent aggregates → one row per team per game),
`players_stats.csv` has three versions, and `Aggregation Level` was added to two files. All
are named contract versions; only the per-game version feeds composition facts.

### Buy types changed taxonomy and thresholds

2021-2022 labels are `Eco: 0-5k`, `Semi-eco: 5-10k`, `Semi-buy: 10-20k`, `Full buy: 20k+`,
with no loadout values. From 2023 the labels are `Pistol`, `Eco` (<10k), `Half Buy`
(10-18k), `Full Buy` (18k+), with values. The conformed `buy_type` maps both. Known
limitation: the half/full boundary is 20k in legacy seasons and 18k in modern ones, so
cross-era economy comparisons are approximate.

### Ambiguous player handles

Scoreboards have handles, not IDs. 259 handles (2021) and 153 (2022) map to several vlr.gg
IDs. They are left unresolved (6.2% and 4.0% of player rows), and leaderboards include only
resolved players. Handles that differ only by letter case can also be different people on
the same team ("MateRy" and "Matery", JO Clan, 2021), so row keys use exact handles.

### Smaller issues

| Issue | Size | Handling |
|---|---|---|
| Exact duplicate rows | eco_rounds 415, overview 60, maps_scores 20, scores 2 (2021-22) | deduplicated within each source file |
| 0-0 forfeit maps with a score row | 14 | excluded from `fct_games` |
| Registry lists maps that were never played (2023+) | about 20% of listed maps | only scored maps become games |
| Rating missing upstream | 37.7% of 2021 rows, 26.2% of 2024 rows | kept NULL; warn-level completeness test |
| Rounds with other than one winner and one loser in raw economy data | 246 (2021-22) | all caused by the duplicate rows above: 0 remain after deduplication (tested) |
| Rows missing a map or match name | 41 map scores, 60 scoreboard rows (2021-22) | warning; cannot be joined |
| Best-of-2 group stages (1-1 results) | 74 (2021) | recognized as `best_of_inferred = 2` |
| New agents (e.g. Miks, March 2026) | — | warn-level test until `seeds/agent_roles.csv` is updated |
| Sponsor renames in result text ("Nightblood Converse") | 2 series | warning |

## Pipeline safeguards

Some checks protect the pipeline's own correctness rather than the source data:

* **Deduplication is scoped to a single source file.** The same player or team appears in
  every season's ID file, and those rows are not duplicates. The per-season resolution
  monitor (`mon_key_resolution`) would show a sharp drop if rows were ever over-deduplicated.
* **Row keys use exact handles.** ID lookup is case-insensitive, but grain keys are not:
  two different players on one team can have handles that differ only by letter case
  (for example "MateRy" and "Matery", JO Clan, 2021). Uniqueness tests enforce every grain.
* **dbt results must belong to the current run.** dbt artifacts are scoped to each lake,
  and the DQ report treats results older than the current run as a failure
  (`dbt_results_current`). A dbt step that crashes before writing results can therefore
  never be reported, or published, on an earlier build's results.
* **Docs generation never touches test results.** `dbt docs generate` writes to its own
  target directory, so the build's `run_results.json` stays intact for the DQ report.

## Adding a check

* **A rule about one model** (a range, a relationship, completeness): add a generic test in
  the model's YAML with `config: {severity: ..., meta: {dq_dimension: ...}}`.
* **A rule across models**: add a singular test in `dbt/tests/` or a monitoring model plus
  an SLO test in `models/monitoring/_monitoring.yml`.
* **A rule about raw files**: add a check to `src/vct_pipeline/quality/checks.py` (bronze
  gate) with a unit test in `tests/unit/test_quality.py`.

Choose `error` when publishing bad data would be worse than publishing nothing; otherwise
`warn`, with a description saying what the warning means.
