# M5 Final Integration Run Guide

Run Spark commands from the repository root. Use native Windows PowerShell for the owner's Windows Authentication setup. The final integration uses SQL Server database `pharma_project`, Kafka on port `19092`, DataGuard M3, and Matcher M2.

## 1. Install dependencies

Use Python 3.11 and Java 17. Activate the repository virtual environment, then install project and streaming requirements:

```bash
python -m pip install -r requirements-dev.txt -r requirements/streaming.txt
```

This includes PySpark 3.5.9, `pymssql`, Windows `pyodbc`, DataGuard dependencies, and Matcher dependencies. Spark downloads the matching Kafka connector the first time `--source kafka` runs; that first run requires internet access.

## 2. Configure the local connection

Copy `.env.example` to `.env` if you do not already have a local `.env`. In `.env`, keep `DATABASE_URL` blank. For the local Windows account, use Windows Authentication with ODBC Driver 18:

```text
SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes
```

Install Microsoft ODBC Driver 17 or 18 if it is not already installed. The Windows account running PowerShell must have access to `pharma_project` and permission to create/read/write the four M5 tables. SQL Login remains supported through `pymssql`; Windows Authentication uses `pyodbc`. For WSL, use SQL Login unless Windows integrated authentication is configured for WSL. Do not commit `.env`.

## 3. Start Kafka and verify topics

From the repo root:

```bash
docker compose -f kafka/docker-compose.yml up -d
docker compose -f kafka/docker-compose.yml ps
```

Kafka should be healthy; the one-shot topic initializer may show as exited successfully. The event topic is `pharma.drug.events.v1`; the DLQ is `pharma.drug.events.dlq.v1`.

## 4. Run the real Spark pipeline from Kafka

Point `--rxnorm-dir` to the folder containing `stg_rxnorm_concept.parquet` and `stg_rxnorm_relation.parquet`:

```bash
python -m streaming.pipeline \
  --source kafka \
  --bootstrap-servers localhost:19092 \
  --topic pharma.drug.events.v1 \
  --dlq-topic pharma.drug.events.dlq.v1 \
  --components real \
  --rxnorm-dir /path/to/staging_final \
  --checkpoint-dir ./data/checkpoints/streaming-kafka \
  --once
```

`--components real` uses `RuleDataGuard(drugname_policy="accept")` with `source="faers"`, plus the real RxNorm matcher. The database target is read from `.env` automatically. Use an existing checkpoint for restarts; Spark resumes from it. Do not delete it during normal operation: deleting the checkpoint resets `batch_id` and may overwrite prior rows in `metrics`.

For continuous processing, omit `--once`. Stop with Ctrl+C and restart with the same checkpoint path.

## 5. Review SQL Server outputs

The sink creates these tables in `pharma_project`:

- `processed`: accepted/processed match results, including `CONFLICT` rows.
- `rejected`: records rejected by DataGuard, including the original raw record and issues.
- `needs_review`: matcher conflicts and DataGuard review cases. Those same matcher results also remain in `processed` to preserve the complete result.
- `metrics`: micro-batch counts and duration.

Connect to `pharma_project` in SQL Server Management Studio and query, for example:

```sql
SELECT match_status, COUNT(*) FROM dbo.processed GROUP BY match_status;
SELECT COUNT(*) FROM dbo.rejected;
SELECT COUNT(*) FROM dbo.needs_review;
SELECT TOP (20) * FROM dbo.metrics ORDER BY batch_id DESC;
```

The helper script can check the configured SQL connection, exact output columns, and row counts
without printing the connection string:

```bash
python scripts/verify_m5_sqlserver.py
```

## 6. DLQ behavior

The M4 producer sends messages that fail event JSON/schema checks to the DLQ before they enter the main topic. Spark sends DataGuard rejections to the same DLQ with `error_stage="dataguard"` and a readable `reason`. Spark DLQ delivery is at-least-once; the same rejection may appear more than once after a replay.

## 7. Tests and scope

Run the project tests from the repo root:

```bash
ruff check .
pytest -q
```

The delivery reports clean-install results from the author's environment. SQL Server was tested with Docker, not yet with the integration owner's local server. Verify the connection string and table creation on that server before the final demonstration. The largest reported load test was 20,000 rows in one batch; larger batches are collected on the Spark driver and have not been load-tested.

See `streaming/INTEGRATION_DECISIONS.md` for the locked database, output table, DataGuard, Kafka, DLQ, and Matcher decisions.
