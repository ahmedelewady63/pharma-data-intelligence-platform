"""Spark Structured Streaming job: events -> guard -> matcher -> database tables.

Sources:  --source file  (a folder of JSONL files, default)  |  --source kafka
Targets:  DATABASE_URL=postgresql://...  or  a SQLite file (--db)

Run from the repo root (file source, SQLite):
    python -m streaming.pipeline --input-dir tests/fixtures --once
"""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from pyspark.sql import DataFrame, SparkSession

from common.interfaces import MockDataGuard, MockDrugMatcher
from common.settings import data_dir
from streaming.dlq import KafkaDlq, NullDlq
from streaming.routing import route_batch
from streaming.schema import CORRUPT_COLUMN, EVENT_SCHEMA, INPUT_SCHEMA
from streaming.sinks import make_sink

log = logging.getLogger("streaming")

DEFAULT_TOPIC = "pharma.drug.events.v1"
DEFAULT_DLQ_TOPIC = "pharma.drug.events.dlq.v1"
DEFAULT_BOOTSTRAP = "localhost:19092"


CONCEPT_FILE = "stg_rxnorm_concept.parquet"
RELATION_FILE = "stg_rxnorm_relation.parquet"
CONCEPT_COLUMNS = ["RXCUI", "SAB", "TTY", "STR", "SUPPRESS"]
RELATION_COLUMNS = ["RXCUI1", "REL", "RXCUI2", "RELA", "SAB"]


def load_real_matcher(rxnorm_dir):
    """Build member 2's RxNormMatcher from the RxNorm staging parquet files.

    Needs member 2's `matching/` package (not part of this delivery), `rapidfuzz` and `pyarrow`.
    The matcher is built ONCE per run (the index is large), then reused by every micro-batch.
    """
    if not rxnorm_dir:
        raise ValueError("--rxnorm-dir (or RXNORM_STAGING_DIR) is required for a real matcher")
    try:
        import pyarrow.parquet as pq

        # imported by name so the import-sorting rule does not depend on where `matching` lives
        matcher_class = importlib.import_module("matching.engine").RxNormMatcher
    except ImportError as error:
        raise RuntimeError(
            "The real matcher needs member 2's `matching/` package, rapidfuzz and pyarrow"
        ) from error
    folder = Path(rxnorm_dir)
    concepts = pq.read_table(folder / CONCEPT_FILE, columns=CONCEPT_COLUMNS).to_pylist()
    relation_path = folder / RELATION_FILE
    relations = (
        pq.read_table(relation_path, columns=RELATION_COLUMNS).to_pylist()
        if relation_path.is_file()
        else []
    )
    log.info("real matcher: %d concepts, %d relations", len(concepts), len(relations))
    return matcher_class(concepts, relations)


def load_real_guard():
    """Member 3's RuleDataGuard (package `dataguard/`, not part of this delivery).

    drugname_policy="accept": the event contract allows a null drugname, so it is not rejected
    (member 3's own advice in dataguard/M5_INTEGRATION.md; change only with member 3 and the team).
    """
    try:
        module = importlib.import_module("dataguard.engine")
    except ImportError as error:
        raise RuntimeError("The real guard needs member 3's `dataguard/` package") from error
    return module.RuleDataGuard(drugname_policy="accept")


def build_components(mode: str, rxnorm_dir=None):
    """ONE flag switches mock <-> real components.

    mock          : MockDataGuard + MockDrugMatcher
    real-matcher  : MockDataGuard + member 2's real matcher (interim mode)
    real          : member 3's RuleDataGuard + member 2's real matcher
    """
    if mode == "mock":
        return MockDataGuard(), MockDrugMatcher()
    if mode == "real-matcher":
        return MockDataGuard(), load_real_matcher(rxnorm_dir)
    if mode == "real":
        return load_real_guard(), load_real_matcher(rxnorm_dir)
    raise ValueError(f"unknown components mode {mode!r}")


def parse_kafka_frame(messages: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Kafka messages ({"value": bytes|str, ...}) -> event dicts.

    Text that is not a JSON object is NOT dropped: it becomes {CORRUPT_COLUMN: text} so the
    guard rejects it and the original text is stored in `rejected.raw_record`.
    Fields that are not in EVENT_SCHEMA are ignored; missing fields become None.
    """
    fields = EVENT_SCHEMA.fieldNames()
    out: list[dict[str, Any]] = []
    for msg in messages:
        value = msg.get("value")
        text = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value
        try:
            obj = json.loads(text)
        except (TypeError, ValueError):
            obj = None
        if isinstance(obj, dict):
            out.append({name: obj.get(name) for name in fields})
        else:
            out.append({name: None for name in fields} | {CORRUPT_COLUMN: text})
    return out


def file_rows_to_records(rows: Iterable[Any]) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in rows]


def kafka_rows_to_records(rows: Iterable[Any]) -> list[dict[str, Any]]:
    return parse_kafka_frame({"value": row["value"]} for row in rows)


def make_batch_handler(
    sink,
    guard,
    matcher,
    to_records: Callable[[Iterable[Any]], list[dict[str, Any]]] = file_rows_to_records,
    dlq=None,
    wrapper: Callable[[Callable], Callable] | None = None,
):
    """Build the foreachBatch function.

    `wrapper` is a test hook (e.g. to crash after the first write). Do not use in production.
    """
    dlq = dlq or NullDlq()

    def handle(batch_df: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        records = to_records(batch_df.collect())
        log.info("batch_start id=%s rows=%d", batch_id, len(records))
        processed_at = datetime.now(timezone.utc).isoformat()
        routed = route_batch(records, guard, matcher, batch_id, processed_at)
        # Events written by an earlier run (replay after crash/restart) are counted, not hidden.
        ids = [r["event_id"] for r in routed.processed + routed.rejected]
        routed.metrics["already_seen_rows"] = len(sink.known_ids(ids)) if ids else 0

        sink.write("processed", routed.processed)
        sink.write("rejected", routed.rejected)
        sink.write("needs_review", routed.needs_review)
        dlq.send(batch_df.sparkSession, routed.rejected)
        routed.metrics["duration_ms"] = int((time.monotonic() - started) * 1000)
        sink.write("metrics", [routed.metrics])
        log.info("batch_done %s", routed.metrics)

    return wrapper(handle) if wrapper else handle


def _session(with_kafka: bool) -> SparkSession:
    import pyspark

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("pharma-streaming")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if with_kafka:  # the file source needs no download, so it also works offline
        # Kafka connector must match the Spark version exactly (Scala 2.12 build).
        builder = builder.config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}",
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run(
    checkpoint_dir,
    target,
    components="mock",
    once=True,
    source="file",
    input_dir=None,
    bootstrap_servers=DEFAULT_BOOTSTRAP,
    topic=DEFAULT_TOPIC,
    dlq_topic=DEFAULT_DLQ_TOPIC,
    starting_offsets="earliest",
    wrapper=None,
    rxnorm_dir=None,
):
    guard, matcher = build_components(components, rxnorm_dir)
    sink = make_sink(target)
    log.info("sink: %s", type(sink).__name__)
    spark = _session(with_kafka=source == "kafka")
    if source == "kafka":
        stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)  # only used on the very first start
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("CAST(value AS STRING) AS value")
        )
        handler = make_batch_handler(
            sink,
            guard,
            matcher,
            kafka_rows_to_records,
            KafkaDlq(bootstrap_servers, dlq_topic, topic),
            wrapper,
        )
    elif source == "file":
        stream = (
            spark.readStream.schema(INPUT_SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
            .json(str(input_dir))
        )
        handler = make_batch_handler(sink, guard, matcher, wrapper=wrapper)
    else:
        raise ValueError(f"unknown source {source!r}")
    writer = stream.writeStream.foreachBatch(handler).option(
        "checkpointLocation", str(checkpoint_dir)
    )
    query = (
        writer.trigger(availableNow=True) if once else writer.trigger(processingTime="5 seconds")
    ).start()
    query.awaitTermination()
    spark.stop()
    return sink


def read_dotenv_value(name: str, path: str = ".env") -> str | None:
    """Value of NAME in a .env file (simple KEY=VALUE lines); None if missing. Never overrides."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        if key.strip() == name:
            return value.strip().strip("'\"")
    return None


def default_target(fallback: str) -> str:
    """--db default: DATABASE_URL, then SQLSERVER_CONNECTION_STRING (environment, then .env)."""
    for name in ("DATABASE_URL", "SQLSERVER_CONNECTION_STRING"):
        value = os.environ.get(name) or read_dotenv_value(name)
        if value:
            return value
    return fallback


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(message)s")
    out_dir = data_dir() / "processed" / "streaming"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="file", choices=["file", "kafka"])
    parser.add_argument("--input-dir", help="folder of JSONL files (file source)")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP),
    )
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC_EVENTS", DEFAULT_TOPIC))
    parser.add_argument("--dlq-topic", default=os.environ.get("KAFKA_TOPIC_DLQ", DEFAULT_DLQ_TOPIC))
    parser.add_argument(
        "--db",
        default=default_target(str(out_dir / "streaming.db")),
        help="DATABASE_URL / SQLSERVER_CONNECTION_STRING (env or .env) or a SQLite file path",
    )
    parser.add_argument(
        "--checkpoint-dir",
        default=os.environ.get("SPARK_CHECKPOINT_DIR", str(Path("data") / "checkpoints")),
    )
    parser.add_argument("--components", default="mock", choices=["mock", "real-matcher", "real"])
    parser.add_argument(
        "--rxnorm-dir",
        default=os.environ.get("RXNORM_STAGING_DIR"),
        help="folder with stg_rxnorm_concept.parquet (and stg_rxnorm_relation.parquet)",
    )
    parser.add_argument("--once", action="store_true", help="process what exists, then stop")
    args = parser.parse_args()
    if args.source == "file" and not args.input_dir:
        parser.error("--input-dir is required with --source file")
    run(
        args.checkpoint_dir,
        args.db,
        args.components,
        args.once,
        args.source,
        args.input_dir,
        args.bootstrap_servers,
        args.topic,
        args.dlq_topic,
        rxnorm_dir=args.rxnorm_dir,
    )


if __name__ == "__main__":
    main()
