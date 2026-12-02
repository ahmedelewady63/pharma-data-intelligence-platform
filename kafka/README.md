# Member 4 - Kafka producer and local broker

This folder contains the local Kafka setup, event producer, and a small Python smoke-test consumer. It uses the shared event contract at `contracts/event_schema.json`. Member 5's Spark Structured Streaming job should consume the same `KAFKA_TOPIC_EVENTS` topic; this consumer is only for checking the handoff and is not the Spark pipeline.

## Included

- `docker-compose.yml`: one-node Apache Kafka in KRaft mode; starts the main and dead-letter topics reproducibly.
- `python -m kafka.cli produce --mode sample`: publishes synthetic sample events.
- `python -m kafka.cli produce --mode staging`: joins the FAERS staging tables and publishes one event per drug row.
- `python -m kafka.cli consume`: reads and validates messages for a local smoke test. It does not replace Spark.
- Invalid JSON or contract-invalid records go to the DLQ and never to the main topic.

## Run on Windows PowerShell

From the repository root, install Kafka dependencies:

```powershell
& .\.venv\Scripts\python.exe -m pip install -r .\requirements\kafka.txt
Copy-Item .\.env.example .\.env
```

Start Docker Desktop, then Kafka and its topics:

```powershell
docker compose -f .\kafka\docker-compose.yml up -d
docker compose -f .\kafka\docker-compose.yml ps
```

Publish the sample and read it back:

```powershell
& .\.venv\Scripts\python.exe -m kafka.cli produce --mode sample
& .\.venv\Scripts\python.exe -m kafka.cli consume --max-messages 5
```

Publish up to 100 events from Member 1's staging output:

```powershell
& .\.venv\Scripts\python.exe -m kafka.cli produce --mode staging --staging-dir .\data\staging --limit 100
```

Stop Kafka but keep its local data:

```powershell
docker compose -f .\kafka\docker-compose.yml down
```

Reset Kafka data and start over (this deletes the Kafka volume):

```powershell
docker compose -f .\kafka\docker-compose.yml down -v
docker compose -f .\kafka\docker-compose.yml up -d
```

The local listener is `localhost:19092` (the Compose mapping avoids conflicts with other local Kafka services). Producer and Spark settings come from `.env`: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_EVENTS`, and `KAFKA_TOPIC_DLQ`. Keep the default event topic `pharma.drug.events.v1` for integration. Compose uses the configured topic names when creating topics.

## Member 5 handoff contract

- Bootstrap server: `KAFKA_BOOTSTRAP_SERVERS` (local default `localhost:19092`)
- Main topic: `KAFKA_TOPIC_EVENTS` (default `pharma.drug.events.v1`)
- Message key: `event_id` (`primaryid-drug_seq`)
- Message value: UTF-8 JSON matching `contracts/event_schema.json`
- Invalid records: `KAFKA_TOPIC_DLQ`; these diagnostic envelopes are not `PharmaDrugEvent` messages.

Each event represents one drug row and carries report-level reaction and outcome arrays. Give Spark its own consumer group and persistent checkpoint; do not reuse the smoke-test group.

## Offline checks

```powershell
& .\.venv\Scripts\python.exe -m pytest kafka\test_kafka.py -q
```

These tests do not require a running Kafka service.
