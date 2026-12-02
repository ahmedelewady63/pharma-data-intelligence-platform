"""Publish valid events to Kafka and route invalid records to the DLQ."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

from kafka.events import validation_error


class Publisher(Protocol):
    def publish(self, topic: str, key: str, value: bytes) -> None: ...


@dataclass
class PublishCounts:
    sent: int = 0
    rejected: int = 0


def publish_record(
    record: Any,
    *,
    publisher: Publisher,
    validator: dict[str, Any],
    events_topic: str,
    dlq_topic: str,
    source_name: str,
    source_line: int | None = None,
    record_error: str | None = None,
) -> bool:
    """Publish valid data to the main topic; invalid data goes to the DLQ only."""
    error = record_error or validation_error(record, validator)
    if error is None:
        key = str(record["event_id"])
        value = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        publisher.publish(events_topic, key, value)
        return True

    envelope = {
        "source_topic": events_topic,
        "source_name": source_name,
        "source_line": source_line,
        "error": error,
        "failed_at": datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z"),
        "original_record": record,
    }
    key = "invalid-" + str(source_line or "record")
    value = json.dumps(envelope, ensure_ascii=False, default=str).encode("utf-8")
    publisher.publish(dlq_topic, key, value)
    return False


class KafkaPublisher:
    """Thin adapter around confluent-kafka's asynchronous Producer."""

    def __init__(self, bootstrap_servers: str) -> None:
        try:
            from confluent_kafka import Producer
        except ImportError as error:
            raise RuntimeError("Install requirements/kafka.txt before using Kafka.") from error
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
            }
        )
        self.failures: list[str] = []

    def publish(self, topic: str, key: str, value: bytes) -> None:
        def on_delivery(error: Any, message: Any) -> None:
            if error:
                self.failures.append(str(error))

        self._producer.produce(topic, key=key.encode("utf-8"), value=value, on_delivery=on_delivery)
        self._producer.poll(0)

    def flush(self, timeout: float = 60.0) -> None:
        remaining = self._producer.flush(timeout)
        if remaining:
            raise TimeoutError(f"{remaining} Kafka messages were not delivered before timeout")
        if self.failures:
            raise RuntimeError("Kafka delivery failed: " + "; ".join(self.failures[:3]))
