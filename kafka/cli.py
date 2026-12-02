"""Command line producer and smoke-test consumer."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from kafka.events import iter_staging_events, load_validator, read_jsonl, validation_error
from kafka.producer import KafkaPublisher, PublishCounts, publish_record

ROOT = Path(__file__).resolve().parents[1]


def _load_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv(ROOT / ".env")
    except ImportError:
        return


def _consumer(bootstrap: str, topic: str, group: str) -> Any:
    try:
        from confluent_kafka import Consumer
    except ImportError as error:
        raise RuntimeError("Install requirements/kafka.txt before using the consumer.") from error
    return Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def _produce(args: argparse.Namespace) -> int:
    validator = load_validator()
    publisher = KafkaPublisher(args.bootstrap)
    counts = PublishCounts()
    if args.mode == "sample":
        for line_number, record, parse_error in read_jsonl(args.input):
            if parse_error:
                publish_record(
                    {"raw_line": record},
                    publisher=publisher,
                    validator=validator,
                    events_topic=args.topic,
                    dlq_topic=args.dlq,
                    source_name=str(args.input),
                    source_line=line_number,
                    record_error=parse_error,
                )
                counts.rejected += 1
            else:
                sent = publish_record(
                    record,
                    publisher=publisher,
                    validator=validator,
                    events_topic=args.topic,
                    dlq_topic=args.dlq,
                    source_name=str(args.input),
                    source_line=line_number,
                )
                counts.sent += int(sent)
                counts.rejected += int(not sent)
            if args.limit and counts.sent + counts.rejected >= args.limit:
                break
    else:
        for record in iter_staging_events(args.staging_dir, limit=args.limit):
            sent = publish_record(
                record,
                publisher=publisher,
                validator=validator,
                events_topic=args.topic,
                dlq_topic=args.dlq,
                source_name="FAERS staging",
            )
            counts.sent += int(sent)
            counts.rejected += int(not sent)
    publisher.flush()
    print(f"Valid events sent: {counts.sent}")
    print(f"Invalid records sent to DLQ: {counts.rejected}")
    return 1 if counts.rejected else 0


def _consume(args: argparse.Namespace) -> int:
    validator = load_validator()
    consumer = _consumer(args.bootstrap, args.topic, args.group)
    valid = invalid = 0
    try:
        consumer.subscribe([args.topic])
        while valid + invalid < args.max_messages:
            message = consumer.poll(args.timeout)
            if message is None:
                break
            if message.error():
                print(f"Kafka error: {message.error()}", file=sys.stderr)
                continue
            try:
                event = json.loads(message.value())
            except (json.JSONDecodeError, UnicodeDecodeError):
                invalid += 1
                print(f"Invalid JSON at {message.topic()} offset {message.offset()}")
                consumer.commit(message=message, asynchronous=False)
                continue
            error = validation_error(event, validator)
            if error:
                invalid += 1
                event_id = (
                    event.get("event_id", "<no id>")
                    if isinstance(event, dict)
                    else "<invalid>"
                )
                print(f"Invalid event {event_id}: {error}")
            else:
                valid += 1
                print(json.dumps(event, ensure_ascii=False))
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
    print(f"Valid={valid}, invalid={invalid}")
    return 1 if invalid else 0


def _add_kafka_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_EVENTS", "pharma.drug.events.v1"))
    parser.add_argument("--dlq", default=os.getenv("KAFKA_TOPIC_DLQ", "pharma.drug.events.dlq.v1"))


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("limit must be at least 1")
    return number


def build_parser() -> argparse.ArgumentParser:
    _load_env()
    parser = argparse.ArgumentParser(description="Kafka tools for the Pharma Data Platform")
    commands = parser.add_subparsers(dest="command", required=True)
    produce = commands.add_parser("produce", help="Validate and publish sample or staged events")
    produce.add_argument("--mode", choices=("sample", "staging"), required=True)
    produce.add_argument("--input", type=Path, default=ROOT / "data" / "sample" / "events.jsonl")
    produce.add_argument("--staging-dir", type=Path, default=ROOT / "data" / "staging")
    produce.add_argument("--limit", type=_positive_int)
    _add_kafka_options(produce)
    produce.set_defaults(handler=_produce)

    consume = commands.add_parser("consume", help="Smoke-test and validate the main topic")
    consume.add_argument("--max-messages", type=int, default=10)
    consume.add_argument("--timeout", type=float, default=10.0)
    consume.add_argument("--group", default="member4-smoke-test")
    _add_kafka_options(consume)
    consume.set_defaults(handler=_consume)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    try:
        raise SystemExit(args.handler(args))
    except (FileNotFoundError, RuntimeError, TimeoutError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        raise SystemExit(2) from error


if __name__ == "__main__":
    main()
