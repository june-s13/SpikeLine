# Streaming demo

Historical games from the gold layer are replayed as the event stream a live match service
might emit. A consumer keeps a live scoreboard and writes snapshots that the dashboard's
Live tab refreshes every few seconds.

```
gold Parquet ──► producer ──► Kafka topic vct.round-events (3 partitions, key = game_id) ──► consumer ──► lake/streaming/*.parquet ──► dashboard
```

## Events

One topic, versioned JSON events. Each game emits
`game_started → (highlight*, round_ended)* → game_ended`.

```json
{
  "event_id": "285206-0042",
  "event_type": "round_ended",
  "event_version": 1,
  "game_id": 285206,
  "sequence": 42,
  "replay_offset_s": 1234.5,
  "payload": {
    "round": 14, "winner": "Team Vitality", "loser": "LOUD",
    "end_reason": "spike_defused", "winner_side": "defense",
    "winner_buy": "full_buy", "loser_buy": "half_buy",
    "score": {"Team Vitality": 8, "LOUD": 6}
  }
}
```

* **Key = `game_id`.** Kafka orders messages within a partition, so each game's events
  stay in order while different games are spread across partitions.
* **`event_id` and `sequence`** let consumers deduplicate and reject stale events.
* **`replay_offset_s`** simulates timing. The source has no timestamps, so each round gets
  an equal share of the map's real duration; `--speed 30` replays 30x faster.

## Delivery semantics

| Side | Setting | Effect |
|---|---|---|
| Producer | `enable.idempotence=true`, `acks=all` | retries never create duplicates in the log |
| Consumer | `enable.auto.commit=false`; commit after each snapshot | at-least-once: a crash replays events since the last snapshot |
| State | skip seen `event_id`s; skip `sequence ≤ last applied`; `round_ended` carries the running score | replays and duplicates have no effect, so the result is effectively exactly-once |

Tested in `tests/unit/test_streaming.py` (duplicates, stale events, joining mid-game) and
end to end in the integration test. A manual run with 40 deliberately duplicated messages
applied 202 of 242 messages and produced the correct final scores.

## Running it

With Docker (Kafka 4.2, KRaft mode, no ZooKeeper):

```bash
docker compose --profile streaming up -d kafka producer consumer
docker compose up -d dashboard        # Live tab at http://localhost:8501
```

Without Docker, using a JSONL file in place of Kafka:

```bash
vct stream produce --latest 3 --speed 0 --out lake/streaming/events.jsonl
vct stream consume --source-file lake/streaming/events.jsonl
```

## Production next steps

* Avro or Protobuf with a schema registry, instead of JSON with a version field.
* A dead-letter topic for undecodable messages (currently logged and skipped).
* Consumer lag and end-to-end latency metrics.
* Real event time from the game servers, which would allow windowed aggregations.
