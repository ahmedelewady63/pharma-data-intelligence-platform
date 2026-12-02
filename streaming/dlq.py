"""Dead-letter queue (DLQ): events the guard rejected are also published to the DLQ topic.

The envelope has the same fields as the Kafka producer's DLQ messages (source_topic,
source_name, source_line, error, failed_at, original_record) so one consumer can read both,
plus two Spark fields: error_stage ("dataguard") and reason (readable text).
source_name tells who wrote it: the producer or "spark-streaming".

Delivery is at-least-once: if Spark replays a micro-batch after a crash, DLQ messages of that
batch can be sent twice. The database tables are idempotent; the DLQ topic is not.
"""

from __future__ import annotations

import json
from typing import Any, Sequence

SOURCE_NAME = "spark-streaming"
ERROR_STAGE = "dataguard"  # the producer rejects before the topic; Spark rejects after parsing


def _reason(issues_json: Any) -> str:
    """One readable line from the guard issues (JSON text), e.g. 'drugname is required'."""
    try:
        messages = [str(i.get("message") or i.get("rule_id")) for i in json.loads(issues_json)]
    except (TypeError, ValueError, AttributeError):
        return str(issues_json)
    return "; ".join(messages)


def build_envelope(row: dict[str, Any], source_topic: str) -> dict[str, Any]:
    """Turn one `rejected` row (see routing.route_batch) into a DLQ message body."""
    try:
        original: Any = json.loads(row["raw_record"])
    except (TypeError, ValueError):
        original = row.get("raw_record")  # unparseable text is sent as it is
    return {
        "source_topic": source_topic,
        "source_name": SOURCE_NAME,
        "source_line": None,
        "error_stage": ERROR_STAGE,
        "reason": _reason(row.get("issues")),
        "error": row.get("issues"),
        "failed_at": row.get("processed_at"),
        "original_record": original,
    }


class NullDlq:
    """Used when there is no Kafka (file source) or the DLQ is switched off."""

    def send(self, spark: Any, rows: Sequence[dict[str, Any]]) -> int:
        return 0


class KafkaDlq:
    def __init__(self, bootstrap_servers: str, dlq_topic: str, source_topic: str):
        self.bootstrap_servers = bootstrap_servers
        self.dlq_topic = dlq_topic
        self.source_topic = source_topic

    def send(self, spark: Any, rows: Sequence[dict[str, Any]]) -> int:
        if not rows:
            return 0
        records = [
            (
                row["event_id"],
                json.dumps(build_envelope(row, self.source_topic), ensure_ascii=False),
            )
            for row in rows
        ]
        frame = spark.createDataFrame(records, ["key", "value"])
        (
            frame.write.format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("topic", self.dlq_topic)
            .save()
        )
        return len(records)
