# Member 5 - Spark Structured Streaming

Consumes event JSON from JSONL files or Kafka, invokes the real DataGuard and Matcher, and writes
idempotent results to SQL Server, PostgreSQL, or SQLite. For the team integration, use SQL Server
database `pharma_project`, Kafka `localhost:19092`, and `--components real`.

- Output tables: `processed`, `rejected`, `needs_review`, `metrics`.
- A matching `CONFLICT` is retained in `processed` and also queued in `needs_review`.
- Kafka DataGuard rejects are sent to `pharma.drug.events.dlq.v1` with
  `error_stage="dataguard"` and a readable `reason`.
- Real mode imports `dataguard.engine.RuleDataGuard` and `matching.engine.RxNormMatcher` from the
  project packages. RxNorm Parquet paths are supplied with `--rxnorm-dir`.

See [RUN_GUIDE.md](RUN_GUIDE.md) for commands and [INTEGRATION_DECISIONS.md](INTEGRATION_DECISIONS.md)
for the locked database and output-table contract.
