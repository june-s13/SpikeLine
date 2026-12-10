"""Generate docs/data_dictionary.md from dbt's manifest and catalog.

The dictionary is built from the same YAML that drives the tests, so the documented
columns, types and checks are always the ones that actually exist.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

from .config import Settings
from .transform import run_dbt

SCHEMAS = ("core", "analytics", "monitoring")

# Descriptions of columns that recur across models. A description in the model's YAML
# always wins; this fills the gaps so every documented column has a definition.
GLOSSARY = {
    "model_name": "Model the completeness metric is computed on.",
    "column_name": "Column the completeness metric is computed on.",
    "rows": "Rows in scope.",
    "null_rows": "Rows where the column is NULL.",
    "source_name": "Name as written by the source.",
    "corrected_name": "Name after the reviewed correction.",
    "source_table": "Bronze table counted.",
    "rows_corrected": "Rows the correction applies to.",
    "maps_played_source": "Maps played according to the source aggregate.",
    "games_ours": "Games in our facts for the same scope.",
    "attack_rate_source": "Attack round-win rate published by the source (maps_stats.csv).",
    "attack_rate_inferred": "Our attack round-win rate from inferred sides.",
    "attack_rate_reported_split": "Attack round-win rate from the source's per-team split.",
    "reported_split_matches": "Whether the per-team split agrees with the source aggregate.",
    "kills_ours": "Kills summed from our facts.",
    "kills_vlr": "Kills in vlr.gg's aggregate.",
    "deaths_ours": "Deaths summed from our facts.",
    "deaths_vlr": "Deaths in vlr.gg's aggregate.",
    "source_rows": "Aggregate rows for the player in the scope.",
    "is_found": "Whether we have games for the player in the scope.",
    "kills_summed": "Per-map kills summed over the series.",
    "kills_rollup": "Kills in the source's 'All Maps' row.",
    "deaths_summed": "Per-map deaths summed over the series.",
    "deaths_rollup": "Deaths in the source's 'All Maps' row.",
    "unit": "What is compared: 'team_round' or 'team_game'.",
    "player_game_id": "Surrogate key: game, team and exact player handle.",
    "player_game_side_id": "Surrogate key: game, team, exact player handle and side.",
    "team_game_id": "Surrogate key: game and team.",
    "team_game_agent_id": "Surrogate key: team-game and agent.",
    "team_round_id": "Surrogate key: game, round and team.",
    "highlight_id": "Surrogate key: game, round, eliminator, eliminated player and highlight type.",
    "draft_action_id": "Surrogate key: series and source row.",
    "role": "Agent role: duelist, initiator, controller or sentinel.",
    "display_name": "Agent name as shown in game.",
    "release_year": "Year the agent was released.",
    "is_in_reference_seed": "False for agents seen in the data but missing from seeds/agent_roles.csv.",
    "games_listed": "Games in the registry on this map (played or not).",
    "handle_variants": "Number of distinct handles the player used.",
    "team_abbreviation": "Short team tag (e.g. 'SEN').",
    "is_international": "True for Champions and Masters events.",
    "is_top_tier": "True for Champions, Masters and the franchised VCT leagues.",
    "stage_count": "Number of stages in the tournament.",
    "team_a_attack_rounds": "Regulation rounds team A won on attack (inferred, validated).",
    "team_a_defense_rounds": "Regulation rounds team A won on defense (inferred, validated).",
    "team_b_attack_rounds": "Regulation rounds team B won on attack (inferred, validated).",
    "team_b_defense_rounds": "Regulation rounds team B won on defense (inferred, validated).",
    "team_a_overtime_rounds": "Overtime rounds won by team A.",
    "team_b_overtime_rounds": "Overtime rounds won by team B.",
    "team_a_attack_rounds_reported": "UNRELIABLE source value: swapped with defense in about half of games.",
    "team_a_defense_rounds_reported": "UNRELIABLE source value: swapped with attack in about half of games.",
    "team_b_attack_rounds_reported": "UNRELIABLE source value: swapped with defense in about half of games.",
    "team_b_defense_rounds_reported": "UNRELIABLE source value: swapped with attack in about half of games.",
    "team_a_maps_won": "Maps won by team A (normalized for Bo1 round scores).",
    "team_b_maps_won": "Maps won by team B (normalized for Bo1 round scores).",
    "maps_played": "Maps played in the series.",
    "team_a_series_score_raw": "Team A's series score exactly as reported.",
    "team_b_series_score_raw": "Team B's series score exactly as reported.",
    "best_of_inferred": "Series format inferred from the score (1, 2, 3 or 5).",
    "reported_winner_name": "Winner as stated in the source's 'X won' text.",
    "player_id_status": "'resolved', 'ambiguous' (handle maps to several IDs) or 'unknown'.",
    "agents_listed": "Agents listed for the player on this map (normally 1).",
    "eliminator_team_name": "Team of the player who got the kill.",
    "eliminator_team_id": "vlr.gg ID of the eliminator's team.",
    "eliminator_name": "Player who got the kill.",
    "eliminator_player_id": "vlr.gg ID of the eliminator, when resolvable.",
    "eliminator_agent": "Agent of the eliminator.",
    "eliminated_team_name": "Team of the player who died.",
    "eliminated_name": "Player who died.",
    "eliminated_agent": "Agent of the player who died.",
    "agent_count": "Number of agents in the composition (should be 5).",
    "duelists": "Duelists in the composition.",
    "initiators": "Initiators in the composition.",
    "controllers": "Controllers in the composition.",
    "sentinels": "Sentinels in the composition.",
    "composition_key": "The five agents, sorted and comma-joined.",
    "avg_loadout_value": "Average team loadout value.",
    "avg_opponent_loadout_value": "Average opponent loadout value.",
    "attack_rounds_won": "Regulation rounds won by the attacking side.",
    "defense_rounds_won": "Regulation rounds won by the defending side.",
    "attack_round_win_rate": "attack_rounds_won / (attack_rounds_won + defense_rounds_won).",
    "attack_round_win_rate_reported": "The same rate from the source's unreliable split, for comparison.",
    "overtime_rate": "Share of maps that went to overtime.",
    "avg_total_rounds": "Average rounds per map.",
    "avg_round_margin": "Average round difference at the end of a map.",
    "median_duration_minutes": "Median map duration in minutes.",
    "agents_used": "Distinct agents picked.",
    "effective_agent_count": "exp(Shannon entropy) of agent pick shares.",
    "distinct_compositions": "Distinct five-agent compositions used.",
    "composition_variety_ratio": "distinct_compositions / team_games.",
    "top_composition_share": "Share of team-games using the most common composition.",
    "picked_games": "Maps picked by a team in the veto.",
    "picker_wins": "Of those, maps won by the picking team.",
    "picker_win_rate": "picker_wins / picked_games.",
    "decider_games": "Maps left over as the decider.",
    "primary_team_name": "Team the player played most games for in the season.",
    "teams_played_for": "Distinct teams in the season.",
    "game_win_rate": "Share of games won.",
    "kd_ratio": "kills / deaths.",
    "kills_per_round": "kills / rounds.",
    "first_kills_per_round": "first_kills / rounds.",
    "first_deaths_per_round": "first_deaths / rounds.",
    "clutches_won": "Distinct rounds with a 1vX clutch win.",
    "aces": "Distinct rounds with a 5k.",
    "most_played_agent": "Agent played most in the season.",
    "agent_pool_size": "Distinct agents played.",
    "rating_rank": "Rank by round-weighted rating within the season.",
    "tournament_key": "Lower-cased tournament name used for matching.",
    "stage_key": "Lower-cased stage name used for matching.",
    "match_type_key": "Lower-cased match type used for matching.",
    "player_name_key": "Lower-cased handle used for matching.",
    "team_name_key": "Lower-cased team name used for matching.",
    "season": "VCT season (calendar year), from the source folder name.",
    "game_id": "vlr.gg game ID: one map played within a series.",
    "match_id": "vlr.gg match ID: one series (Bo1, Bo3, Bo5).",
    "tournament_id": "vlr.gg tournament ID.",
    "stage_id": "vlr.gg stage ID within a tournament.",
    "tournament_name": "Tournament name.",
    "stage_name": "Stage name (e.g. 'Group Stage', 'Playoffs').",
    "match_type": "Bracket position (e.g. 'Upper Final').",
    "match_name": "Series name as listed by the source ('Team A vs Team B').",
    "map_name": "Map name.",
    "team_name": "Team name, after reviewed corrections.",
    "team_id": "vlr.gg team ID; NULL when the name could not be resolved unambiguously.",
    "opponent_team_name": "The other team in the game.",
    "player_id": "vlr.gg player ID; NULL when the handle is ambiguous within the season.",
    "player_name": "Player handle as written in the source.",
    "won": "Whether the team (or the player's team) won.",
    "rounds_played": "Rounds played on the map.",
    "rating": "vlr.gg rating (1.0 is average).",
    "average_combat_score": "Average combat score per round (ACS).",
    "kills": "Kills.",
    "deaths": "Deaths.",
    "assists": "Assists.",
    "kill_death_diff": "Kills minus deaths.",
    "kast": "Share of rounds with a kill, assist, survival or trade (0-1).",
    "average_damage_per_round": "Average damage per round (ADR).",
    "headshot_rate": "Share of hits that were headshots (0-1).",
    "first_kills": "Rounds in which the player got the first kill.",
    "first_deaths": "Rounds in which the player died first.",
    "first_kill_death_diff": "First kills minus first deaths.",
    "agent_name": "Normalized agent key (lower-case, letters only), e.g. 'kayo'.",
    "agent_display_name": "Agent name as shown in game.",
    "agents": "Agents played, normalized and sorted.",
    "side": "'attack' or 'defense'.",
    "round_number": "Round number within the map (1-24 regulation, 25+ overtime).",
    "round_phase": "'first_half' (1-12), 'second_half' (13-24) or 'overtime'.",
    "is_pistol_round": "True for rounds 1 and 13.",
    "buy_type": "Conformed buy type: pistol, eco, half_buy, full_buy.",
    "buy_type_source": "Buy-type label as written in the source.",
    "buy_type_taxonomy": "'legacy' (2021-2022 labels) or 'modern' (2023+ labels).",
    "opponent_buy_type": "The opponent's conformed buy type in the same round.",
    "loadout_value": "Team loadout value in credits (2023+).",
    "opponent_loadout_value": "The opponent's loadout value in the same round.",
    "remaining_credits": "Team credits left after buying.",
    "round_end_reason": "elimination, spike_detonated, spike_defused or time_expired.",
    "side_confidence": "Share of side-revealing rounds that agree with the inferred starting side.",
    "opponent_rounds_won_before": "Rounds the opponent had won before this round.",
    "team_a_name": "First team as listed by the source.",
    "team_b_name": "Second team as listed by the source.",
    "team_a_id": "vlr.gg ID of team A.",
    "team_b_id": "vlr.gg ID of team B.",
    "team_a_rounds": "Rounds won by team A.",
    "team_b_rounds": "Rounds won by team B.",
    "total_rounds": "Rounds played on the map.",
    "round_margin": "Absolute difference in rounds won.",
    "went_to_overtime": "True if the map went past 24 rounds.",
    "duration_seconds": "Map duration in seconds.",
    "winner_team_name": "Winning team.",
    "winner_team_id": "vlr.gg ID of the winning team.",
    "picked_by_team_name": "Team that picked the map in the veto (NULL for deciders).",
    "highlight_type": "'2k'-'5k' (multi-kill) or '1v1'-'1v5' (clutch).",
    "highlight_category": "'multikill' or 'clutch'.",
    "highlight_size": "Kills in the multi-kill, or opponents in the clutch.",
    "action": "'pick' or 'ban'.",
    "action_number": "Position in the veto sequence (1 = first action).",
    "games": "Number of games (maps).",
    "picks": "Team-games in which the agent was played.",
    "wins": "Of those, team-games won.",
    "team_games": "Team-games in scope (two per map played).",
    "pick_rate": "picks / team_games.",
    "win_rate": "Share won.",
    "rounds": "Rounds in scope.",
    "rounds_won": "Of those, rounds won.",
    "check_name": "Name of the monitoring check.",
    "numerator": "Rows meeting the check.",
    "denominator": "Rows in scope.",
    "rate": "numerator / denominator.",
    "compared": "Units compared.",
    "agreeing": "Units that agree.",
    "agreement_rate": "agreeing / compared.",
    "is_match": "True when both sources agree exactly.",
    "null_rate": "Share of rows where the column is NULL.",
    "first_season": "First season the entity appears in.",
    "last_season": "Last season the entity appears in.",
    "event_tier": "Champions, Masters, VCT League, Qualifier, Challengers or Third-party.",
    "region": "Region derived from the tournament name.",
}
SCHEMA_TITLES = {
    "core": "Core marts (star schema)",
    "analytics": "Analytics marts",
    "monitoring": "Data quality monitoring",
}


def _tests_by_column(manifest: dict) -> dict[tuple[str, str | None], list[str]]:
    tests: dict[tuple[str, str | None], list[str]] = defaultdict(list)
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") != "test":
            continue
        attached = node.get("attached_node")
        if not attached:
            continue
        meta = (node.get("test_metadata") or {}).get("name") or node.get("name")
        severity = (node.get("config") or {}).get("severity", "error").lower()
        label = meta if severity == "error" else f"{meta} (warn)"
        tests[(attached, node.get("column_name"))].append(label)
    return tests


def render_dictionary(manifest: dict, catalog: dict) -> str:
    tests = _tests_by_column(manifest)
    catalog_nodes = catalog.get("nodes", {})
    models = sorted(
        (
            n
            for n in manifest.get("nodes", {}).values()
            if n.get("resource_type") == "model" and n.get("schema") in SCHEMAS
        ),
        key=lambda n: (SCHEMAS.index(n["schema"]), n["name"]),
    )
    out = [
        "# Data dictionary",
        "",
        f"_Generated by `vct docs` from dbt metadata on {datetime.now(UTC):%Y-%m-%d}. Do not edit by hand._",
        "",
        "Tests marked _(warn)_ report without failing the build. Every other test blocks publishing.",
        "",
    ]
    current_schema = None
    for model in models:
        if model["schema"] != current_schema:
            current_schema = model["schema"]
            out += [f"## {SCHEMA_TITLES[current_schema]} (`{current_schema}`)", ""]
        uid = model["unique_id"]
        out += [f"### `{current_schema}.{model['name']}`", "", (model.get("description") or "").strip(), ""]
        model_tests = tests.get((uid, None), [])
        if model_tests:
            out += ["Model tests: " + ", ".join(f"`{t}`" for t in sorted(model_tests)), ""]
        cat_cols = (catalog_nodes.get(uid) or {}).get("columns", {})
        doc_cols = model.get("columns", {})
        names = sorted(cat_cols, key=lambda c: cat_cols[c].get("index", 0)) if cat_cols else list(doc_cols)
        if not names:
            continue
        out += ["| column | type | description | tests |", "|---|---|---|---|"]
        for col in names:
            ctype = (cat_cols.get(col) or {}).get("type", "")
            desc = (doc_cols.get(col) or doc_cols.get(col.lower()) or {}).get("description") or GLOSSARY.get(col, "")
            desc = " ".join(desc.split()).replace("|", "\\|")
            col_tests = ", ".join(sorted(tests.get((uid, col), [])))
            out.append(f"| `{col}` | {ctype.lower()} | {desc} | {col_tests} |")
        out.append("")
    return "\n".join(out)


def docs_target_dir(settings: Settings) -> Path:
    """Separate from the build's target dir: `dbt docs generate` rewrites run_results.json,
    which would otherwise replace the build's test results that the DQ report reads."""
    return settings.lake_dir / "_dbt" / "docs"


def generate_data_dictionary(settings: Settings, out_path: Path) -> Path:
    target = docs_target_dir(settings)
    if not run_dbt(settings, ["docs", "generate", "--target-path", str(target)]):
        raise RuntimeError("dbt docs generate failed")
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    catalog = json.loads((target / "catalog.json").read_text(encoding="utf-8"))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(render_dictionary(manifest, catalog), encoding="utf-8")
    return out_path
