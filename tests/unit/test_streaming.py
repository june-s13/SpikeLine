import json

from vct_pipeline.streaming.consumer import JsonlSource, LiveState
from vct_pipeline.streaming.producer import JsonlSink, replay


def _ev(game_id: int, seq: int, event_type: str, payload: dict, offset: float = 0.0) -> dict:
    return {
        "event_id": f"{game_id}-{seq:04d}",
        "event_type": event_type,
        "event_version": 1,
        "game_id": game_id,
        "sequence": seq,
        "replay_offset_s": offset,
        "payload": payload,
    }


GAME = [
    _ev(1, 0, "game_started", {"teams": ["A", "B"], "map": "Bind", "season": 2026}),
    _ev(
        1,
        1,
        "highlight",
        {
            "round": 1,
            "player": "p1",
            "team": "A",
            "highlight_type": "3k",
            "category": "multikill",
            "victims": ["x", "y", "z"],
        },
        50,
    ),
    _ev(
        1,
        2,
        "round_ended",
        {
            "round": 1,
            "winner": "A",
            "loser": "B",
            "end_reason": "elimination",
            "winner_buy": "pistol",
            "loser_buy": "pistol",
            "score": {"A": 1, "B": 0},
        },
        100,
    ),
    _ev(
        1,
        3,
        "round_ended",
        {
            "round": 2,
            "winner": "B",
            "loser": "A",
            "end_reason": "spike_detonated",
            "winner_buy": "eco",
            "loser_buy": "full_buy",
            "score": {"A": 1, "B": 1},
        },
        200,
    ),
    _ev(1, 4, "game_ended", {"winner": "B", "score": {"A": 1, "B": 1}}, 201),
]


def test_live_state_applies_events_in_order() -> None:
    state = LiveState()
    assert all(state.apply(e) for e in GAME)
    row = state.game_rows()[0]
    assert (row["team_a"], row["team_a_score"], row["team_b"], row["team_b_score"]) == ("A", 1, "B", 1)
    assert row["status"] == "final" and row["eco_upsets"] == 1 and row["highlights"] == 1


def test_duplicates_and_stale_events_are_ignored() -> None:
    state = LiveState()
    for e in GAME[:3]:
        state.apply(e)
    assert state.apply(GAME[1]) is False  # redelivered duplicate
    stale = {**GAME[1], "event_id": "1-late"}  # unseen id but an old sequence
    assert state.apply(stale) is False
    assert state.stats["duplicates_skipped"] == 1 and state.stats["stale_skipped"] == 1
    assert state.game_rows()[0]["team_a_score"] == 1


def test_state_is_built_when_joining_mid_game() -> None:
    state = LiveState()
    state.apply(GAME[3])
    row = state.game_rows()[0]
    assert row["team_b_score"] == 1 and row["rounds_played"] == 2


def test_replay_respects_speed_and_roundtrips_through_jsonl(tmp_path) -> None:
    waits: list[float] = []
    path = tmp_path / "events.jsonl"
    sink = JsonlSink(path)
    assert replay(GAME, sink, speed=10.0, sleep=waits.append) == len(GAME)
    sink.close()
    assert waits == [5.0, 5.0, 10.0, 0.1]  # offset gaps / speed
    lines = [json.loads(line) for line in path.read_text().splitlines()]
    assert {line["key"] for line in lines} == {"1"}

    source, state = JsonlSource(path), LiveState()
    while (event := source.poll(0)) is not None:
        state.apply(event)
    assert state.stats["applied"] == len(GAME)
