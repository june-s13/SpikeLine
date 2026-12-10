"""Live scoreboard consumer.

Delivery is at-least-once: offsets are committed only after the state they produced has
been written to a snapshot. A crash between the two means some events are delivered again.
Applying events is idempotent (duplicate event_ids are skipped, and a sequence at or below
a game's last applied sequence is rejected), so the state ends up the same as if every
event had arrived exactly once.

Snapshots are written atomically to lake/streaming/ as Parquet, where the dashboard's
Live page reads them.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from ..config import Settings

log = logging.getLogger(__name__)


@dataclass
class GameState:
    game_id: int
    season: int | None = None
    map_name: str | None = None
    tournament: str | None = None
    teams: list[str] = field(default_factory=list)
    score: dict[str, int] = field(default_factory=dict)
    status: str = "live"
    rounds_played: int = 0
    last_sequence: int = -1
    end_reasons: Counter = field(default_factory=Counter)
    eco_upsets: int = 0  # rounds won by an eco or half buy against a full buy
    highlights: int = 0
    winner: str | None = None
    updated_at: str = ""


class LiveState:
    def __init__(self, dedupe_window: int = 200_000):
        self.games: dict[int, GameState] = {}
        self.highlights: list[dict] = []
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._window = dedupe_window
        self.stats = Counter()

    def _game(self, game_id: int) -> GameState:
        # Created lazily as well, so a consumer that joins mid-game still builds state.
        if game_id not in self.games:
            self.games[game_id] = GameState(game_id=game_id)
        return self.games[game_id]

    def apply(self, event: dict) -> bool:
        """Apply one event. Returns False if it was a duplicate or stale."""
        event_id = event["event_id"]
        if event_id in self._seen:
            self.stats["duplicates_skipped"] += 1
            return False
        self._seen[event_id] = None
        if len(self._seen) > self._window:
            self._seen.popitem(last=False)

        game = self._game(int(event["game_id"]))
        if event["sequence"] <= game.last_sequence:
            self.stats["stale_skipped"] += 1
            return False

        payload = event.get("payload") or {}
        kind = event["event_type"]
        if kind == "game_started":
            game.season = payload.get("season")
            game.map_name = payload.get("map")
            game.tournament = payload.get("tournament")
            game.teams = list(payload.get("teams") or [])
            game.score = dict.fromkeys(game.teams, 0)
        elif kind == "round_ended":
            # The event carries the running score, so applying it is idempotent.
            game.score = dict(payload.get("score") or game.score)
            if not game.teams:  # joined mid-game: recover the teams from the score
                game.teams = list(game.score)
            game.rounds_played = max(game.rounds_played, int(payload.get("round", 0)))
            game.end_reasons[payload.get("end_reason") or "unknown"] += 1
            if payload.get("loser_buy") == "full_buy" and payload.get("winner_buy") in ("eco", "half_buy"):
                game.eco_upsets += 1
        elif kind == "highlight":
            game.highlights += 1
            self.highlights.append(
                {
                    "game_id": game.game_id,
                    "sequence": event["sequence"],
                    "round": payload.get("round"),
                    "player": payload.get("player"),
                    "team": payload.get("team"),
                    "agent": payload.get("agent"),
                    "highlight_type": payload.get("highlight_type"),
                    "category": payload.get("category"),
                    "victims": ", ".join(payload.get("victims") or []),
                }
            )
        elif kind == "game_ended":
            game.status = "final"
            game.winner = payload.get("winner")
            game.score = dict(payload.get("score") or game.score)
        else:
            self.stats["unknown_event_type"] += 1
            return False

        game.last_sequence = event["sequence"]
        game.updated_at = datetime.now(UTC).isoformat()
        self.stats["applied"] += 1
        return True

    def game_rows(self) -> list[dict]:
        rows = []
        for g in self.games.values():
            team_a, team_b = [*g.teams, None, None][:2]
            rows.append(
                {
                    "game_id": g.game_id,
                    "season": g.season,
                    "tournament": g.tournament,
                    "map_name": g.map_name,
                    "team_a": team_a,
                    "team_b": team_b,
                    "team_a_score": g.score.get(team_a, 0) if team_a else None,
                    "team_b_score": g.score.get(team_b, 0) if team_b else None,
                    "rounds_played": g.rounds_played,
                    "status": g.status,
                    "winner": g.winner,
                    "eco_upsets": g.eco_upsets,
                    "highlights": g.highlights,
                    "end_reasons": json.dumps(dict(g.end_reasons)),
                    "last_sequence": g.last_sequence,
                    "updated_at": g.updated_at,
                }
            )
        return rows


# --------------------------------------------------------------------- sources
class EventSource(Protocol):
    def poll(self, timeout: float) -> dict | None: ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


class JsonlSource:
    def __init__(self, path: Path):
        self._lines = Path(path).read_text(encoding="utf-8").splitlines()
        self._i = 0

    def poll(self, timeout: float) -> dict | None:
        while self._i < len(self._lines):
            line = self._lines[self._i]
            self._i += 1
            if line.strip():
                record = json.loads(line)
                return record.get("event", record)
        return None

    def commit(self) -> None:
        pass

    def close(self) -> None:
        pass


class KafkaSource:
    def __init__(self, bootstrap: str, topic: str, group_id: str):
        from confluent_kafka import Consumer  # optional dependency: pip install .[streaming]

        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group_id,
                "enable.auto.commit": False,  # commit only after state is snapshotted
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.subscribe([topic])

    def poll(self, timeout: float) -> dict | None:
        msg = self.consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            log.warning("kafka error: %s", msg.error())
            return None
        try:
            return json.loads(msg.value())
        except (TypeError, ValueError):
            log.error("skipping undecodable message at offset %s", msg.offset())
            return None

    def commit(self) -> None:
        try:
            self.consumer.commit(asynchronous=False)
        except Exception as exc:
            log.debug("commit skipped: %s", exc)

    def close(self) -> None:
        self.consumer.close()


# --------------------------------------------------------------------- snapshots
def _write_parquet_atomic(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(pa.Table.from_pylist(rows) if rows else pa.table({}), tmp)
    os.replace(tmp, path)


def write_snapshot(state: LiveState, streaming_dir: Path) -> None:
    _write_parquet_atomic(state.game_rows(), streaming_dir / "live_games.parquet")
    _write_parquet_atomic(state.highlights[-500:], streaming_dir / "live_highlights.parquet")
    status = {**state.stats, "snapshot_at": datetime.now(UTC).isoformat(), "games": len(state.games)}
    (streaming_dir / "consumer_status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")


def run_consumer(
    settings: Settings,
    bootstrap: str | None = None,
    topic: str = "vct.round-events",
    group_id: str = "vct-live-scoreboard",
    source_file: str | None = None,
    max_events: int | None = None,
    idle_timeout_s: float | None = None,
    snapshot_every: int = 20,
) -> dict:
    if not bootstrap and not source_file:
        raise ValueError("Give --bootstrap (Kafka) or --source-file (JSONL).")
    source: EventSource = KafkaSource(bootstrap, topic, group_id) if bootstrap else JsonlSource(Path(source_file))
    if source_file and idle_timeout_s is None:
        idle_timeout_s = 0.0  # a file has a definite end
    state = LiveState()
    received, last_event_at = 0, time.monotonic()
    try:
        while max_events is None or received < max_events:
            event = source.poll(1.0)
            if event is None:
                if idle_timeout_s is not None and time.monotonic() - last_event_at >= idle_timeout_s:
                    break
                continue
            last_event_at = time.monotonic()
            received += 1
            state.apply(event)
            if received % snapshot_every == 0:
                write_snapshot(state, settings.streaming_dir)
                source.commit()
    finally:
        write_snapshot(state, settings.streaming_dir)
        source.commit()
        source.close()
    return {"received": received, **state.stats, "games": len(state.games)}
