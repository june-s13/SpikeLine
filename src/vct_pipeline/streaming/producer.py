"""Replay producer: publishes game events to Kafka, or to a JSONL file for local runs and tests."""

from __future__ import annotations

import json
import logging
import sys
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Protocol

from ..config import Settings
from .events import load_replay_events

log = logging.getLogger(__name__)


class EventSink(Protocol):
    def send(self, key: str, event: dict) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class JsonlSink:
    """Writes {"key": ..., "event": ...} lines to a file, or to stdout when path is None."""

    def __init__(self, path: Path | None = None):
        self.path = path
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(path, "w", encoding="utf-8") if path else sys.stdout  # noqa: SIM115

    def send(self, key: str, event: dict) -> None:
        self._fh.write(json.dumps({"key": key, "event": event}) + "\n")

    def flush(self) -> None:
        self._fh.flush()

    def close(self) -> None:
        if self.path:
            self._fh.close()


class KafkaSink:
    """Idempotent Kafka producer (acks=all, enable.idempotence) keyed by game_id."""

    def __init__(self, bootstrap: str, topic: str, partitions: int = 3):
        from confluent_kafka import Producer  # optional dependency: pip install .[streaming]

        self.topic = topic
        ensure_topic(bootstrap, topic, partitions)
        self.errors: list[str] = []
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": "vct-replay-producer",
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 10,
                "compression.type": "zstd",
            }
        )

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.errors.append(str(err))
            log.error("delivery failed for key %s: %s", msg.key(), err)

    def send(self, key: str, event: dict) -> None:
        self.producer.produce(
            self.topic, key=key.encode(), value=json.dumps(event).encode(), on_delivery=self._on_delivery
        )
        self.producer.poll(0)

    def flush(self) -> None:
        remaining = self.producer.flush(30)
        if remaining or self.errors:
            raise RuntimeError(f"{remaining} messages undelivered, {len(self.errors)} delivery errors")

    def close(self) -> None:
        self.flush()


def ensure_topic(bootstrap: str, topic: str, partitions: int = 3) -> None:
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    try:
        futures[topic].result(timeout=15)
        log.info("created topic %s (%d partitions)", topic, partitions)
    except KafkaException as exc:
        if "TOPIC_ALREADY_EXISTS" not in str(exc):
            raise


def replay(
    events: Iterable[dict], sink: EventSink, speed: float = 20.0, sleep: Callable[[float], None] = time.sleep
) -> int:
    """Send events in order, waiting between them to simulate real time / speed.

    speed=0 sends as fast as possible.
    """
    sent, previous = 0, 0.0
    for event in events:
        if speed > 0:
            delay = (event["replay_offset_s"] - previous) / speed
            if delay > 0:
                sleep(delay)
            previous = event["replay_offset_s"]
        sink.send(str(event["game_id"]), event)
        sent += 1
    sink.flush()
    return sent


def run_producer(
    settings: Settings,
    game_ids: list[int] | None = None,
    latest: int = 3,
    bootstrap: str | None = None,
    topic: str = "vct.round-events",
    speed: float = 20.0,
    out: str | None = None,
) -> int:
    events = load_replay_events(settings.gold_dir, game_ids=game_ids, latest=latest)
    if not bootstrap and not out:
        raise ValueError("Give --bootstrap (Kafka) or --out (JSONL file).")
    sink: EventSink = KafkaSink(bootstrap, topic) if bootstrap else JsonlSink(Path(out))
    log.info("replaying %d events from %d games at %sx", len(events), len({e["game_id"] for e in events}), speed)
    try:
        return replay(events, sink, speed)
    finally:
        sink.close()
