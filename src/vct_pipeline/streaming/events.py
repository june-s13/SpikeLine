"""Event model for the live replay demo.

Historical games are replayed as the event stream a live match service might emit:

    game_started -> (highlight*, round_ended)* -> game_ended

Each event has a stable `event_id` and a per-game `sequence`. Messages are keyed by game_id,
so Kafka keeps each game's events in order within one partition while different games
spread across partitions. Consumers can therefore deduplicate (at-least-once delivery
means duplicates happen) and reject stale out-of-order events.

The source has no timestamps, so replay timing is simulated: each round gets an equal
share of the map's real duration.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

EVENT_VERSION = 1
DEFAULT_ROUND_SECONDS = 100.0


def _fetch_dicts(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _event(game_id: int, seq: int, event_type: str, offset: float, payload: dict) -> dict:
    return {
        "event_id": f"{game_id}-{seq:04d}",
        "event_type": event_type,
        "event_version": EVENT_VERSION,
        "game_id": game_id,
        "sequence": seq,
        "replay_offset_s": round(offset, 3),
        "payload": payload,
    }


def load_replay_events(gold_dir: Path, game_ids: list[int] | None = None, latest: int = 3) -> list[dict]:
    """Build replay events from published gold Parquet, interleaved across games by time."""
    core = Path(gold_dir) / "core"
    for name in ("fct_games", "fct_team_rounds", "fct_round_highlights", "dim_tournaments"):
        if not (core / f"{name}.parquet").exists():
            raise FileNotFoundError(f"{core / name}.parquet not found; run the pipeline and `vct publish` first.")

    def p(name: str) -> str:
        return f"read_parquet('{(core / f'{name}.parquet').as_posix()}')"

    con = duckdb.connect()
    try:
        if game_ids:
            selected = list(game_ids)
        else:
            selected = [
                r[0]
                for r in con.execute(
                    f"select game_id from {p('fct_games')} order by season desc, game_id desc limit ?", [latest]
                ).fetchall()
            ]
        if not selected:
            return []
        placeholders = ",".join("?" * len(selected))
        games = _fetch_dicts(
            con,
            f"""
            select g.game_id, g.match_id, g.season, g.map_name, g.team_a_name, g.team_b_name,
                   g.team_a_rounds, g.team_b_rounds, g.winner_team_name, g.total_rounds,
                   g.duration_seconds, t.tournament_name, t.event_tier
            from {p("fct_games")} g
            left join {p("dim_tournaments")} t using (tournament_id)
            where g.game_id in ({placeholders})
            order by g.game_id""",
            selected,
        )
        rounds = _fetch_dicts(
            con,
            f"""
            select game_id, round_number, team_name as winner, opponent_team_name as loser,
                   round_end_reason, side as winner_side, buy_type as winner_buy,
                   opponent_buy_type as loser_buy, loadout_value as winner_loadout,
                   opponent_loadout_value as loser_loadout
            from {p("fct_team_rounds")}
            where game_id in ({placeholders}) and won
            order by game_id, round_number""",
            selected,
        )
        highlights = _fetch_dicts(
            con,
            f"""
            select game_id, round_number, eliminator_name as player, eliminator_team_name as team,
                   eliminator_agent as agent, highlight_type, highlight_category,
                   list(eliminated_name order by eliminated_name) as victims
            from {p("fct_round_highlights")}
            where game_id in ({placeholders})
            group by all
            order by game_id, round_number, highlight_category desc, player""",
            selected,
        )
    finally:
        con.close()

    rounds_by_game: dict[int, list[dict]] = {}
    for r in rounds:
        rounds_by_game.setdefault(r["game_id"], []).append(r)
    highlights_by_round: dict[tuple[int, int], list[dict]] = {}
    for h in highlights:
        highlights_by_round.setdefault((h["game_id"], h["round_number"]), []).append(h)

    events: list[dict] = []
    for g in games:
        gid = g["game_id"]
        teams = [g["team_a_name"], g["team_b_name"]]
        game_rounds = rounds_by_game.get(gid, [])
        n_rounds = g["total_rounds"] or len(game_rounds) or 1
        round_s = (g["duration_seconds"] / n_rounds) if g["duration_seconds"] else DEFAULT_ROUND_SECONDS
        seq = 0
        events.append(
            _event(
                gid,
                seq,
                "game_started",
                0.0,
                {
                    "match_id": g["match_id"],
                    "season": g["season"],
                    "map": g["map_name"],
                    "tournament": g["tournament_name"],
                    "event_tier": g["event_tier"],
                    "teams": teams,
                },
            )
        )
        score = dict.fromkeys(teams, 0)
        for r in game_rounds:
            n = r["round_number"]
            for h in highlights_by_round.get((gid, n), []):
                seq += 1
                events.append(
                    _event(
                        gid,
                        seq,
                        "highlight",
                        (n - 0.5) * round_s,
                        {
                            "round": n,
                            "player": h["player"],
                            "team": h["team"],
                            "agent": h["agent"],
                            "highlight_type": h["highlight_type"],
                            "category": h["highlight_category"],
                            "victims": list(h["victims"]),
                        },
                    )
                )
            score[r["winner"]] = score.get(r["winner"], 0) + 1
            seq += 1
            events.append(
                _event(
                    gid,
                    seq,
                    "round_ended",
                    n * round_s,
                    {
                        "round": n,
                        "winner": r["winner"],
                        "loser": r["loser"],
                        "end_reason": r["round_end_reason"],
                        "winner_side": r["winner_side"],
                        "winner_buy": r["winner_buy"],
                        "loser_buy": r["loser_buy"],
                        "winner_loadout": r["winner_loadout"],
                        "loser_loadout": r["loser_loadout"],
                        "score": dict(score),
                    },
                )
            )
        seq += 1
        events.append(
            _event(
                gid,
                seq,
                "game_ended",
                n_rounds * round_s + 1,
                {
                    "winner": g["winner_team_name"],
                    "score": {g["team_a_name"]: g["team_a_rounds"], g["team_b_name"]: g["team_b_rounds"]},
                },
            )
        )

    # Interleave games as if they were live at the same time; the sort is stable, so each
    # game's own order is preserved.
    events.sort(key=lambda e: (e["replay_offset_s"], e["game_id"], e["sequence"]))
    return events
