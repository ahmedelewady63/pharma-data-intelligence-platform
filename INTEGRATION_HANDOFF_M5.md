# M5 integration handoff

This overlay integrates M5 v5 with the current project contracts and the integration owner's
decisions. Extract the ZIP at the repository root and replace the listed project files.

## Locked settings

- Database: SQL Server, database `pharma_project`.
- Kafka: `localhost:19092`; event topic `pharma.drug.events.v1`; DLQ
  `pharma.drug.events.dlq.v1`.
- Components: `--components real` loads `RuleDataGuard(drugname_policy="accept")` and the real
  RxNorm matcher. RxNorm files are supplied with `--rxnorm-dir`.
- DataGuard source: `faers`; `drugname` null remains accepted according to the event contract.
- M6 output tables and columns are specified in `streaming/INTEGRATION_DECISIONS.md`.
- `CONFLICT` results remain in `processed` and are also inserted into `needs_review`.
- Spark DataGuard rejects are sent to the DLQ with `error_stage=dataguard` and `reason`.
- Kafka port is unified to `19092` in `.env.example`, Compose, and the M5 run guide.

## Local SQL Server connection

For your local Windows SQL Server, use Windows Authentication in your untracked `.env` file:

```text
SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes
```

The integrated sink supports Windows Authentication through `pyodbc` with Microsoft ODBC Driver
17 or 18; SQL Login remains supported through `pymssql`. For this local development connection,
`TrustServerCertificate=yes` permits a self-signed SQL Server certificate while keeping encryption
enabled. Use a properly trusted certificate for deployed environments. Do not commit `.env`. The
integration owner's local instance still needs a connection smoke test.

## Verification

The code-level project test suite passes in the integration work environment. Spark runtime tests
skip where PySpark is not installed. Use `streaming/RUN_GUIDE.md` to install M5 requirements,
run the real pipeline, and verify the local SQL Server tables. Keep the Spark checkpoint between
restarts; deleting it resets `batch_id` and may overwrite older metrics rows.
