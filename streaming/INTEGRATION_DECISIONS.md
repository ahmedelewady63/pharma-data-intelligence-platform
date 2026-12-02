# Final integration decisions for M5

These decisions supersede conflicting provisional notes in `DECISIONS.md` and `RUN_GUIDE.md`.

## Database and M6 outputs

- Target: the integration owner's local SQL Server database `pharma_project`.
- Connection: use Windows Authentication on the integration owner's local Windows machine, or SQL
  Login when running elsewhere. Put the connection in the untracked `.env` under
  `SQLSERVER_CONNECTION_STRING`.
  Do not commit credentials. `DATABASE_URL`, if set, takes precedence; leave it blank to use
  `SQLSERVER_CONNECTION_STRING`.
- The database owner ensures the database exists. M5 creates its four output tables on startup.
- M6 reads the tables below. `CONFLICT` and `NEEDS_REVIEW` rows are present in both `processed`
  and `needs_review`: `processed` preserves the full matching result and `needs_review` is the
  review queue.

| Table | Columns, in order | Key |
|---|---|---|
| `processed` | `event_id`, `original_drug_name`, `match_status`, `matched_drug_id`, `confidence_score`, `matching_evidence`, `quality_status`, `processed_at`, `batch_id` | `event_id` |
| `rejected` | `event_id`, `drugname`, `quality_status`, `issues`, `raw_record`, `processed_at`, `batch_id` | `event_id` |
| `needs_review` | `event_id`, `original_drug_name`, `review_reason`, `match_status`, `quality_status`, `processed_at`, `batch_id` | `event_id` |
| `metrics` | `batch_id`, `input_rows`, `duplicate_rows`, `already_seen_rows`, `processed_rows`, `rejected_rows`, `needs_review_rows`, `duration_ms`, `processed_at` | `batch_id` |

## Component and event contracts

- `--components real` uses `dataguard.engine.RuleDataGuard(drugname_policy="accept")` and the
  real `matching.engine.RxNormMatcher`.
- Streaming events call DataGuard with `source="faers"`. Empty `drugname` is accepted because
  the shared event contract marks it nullable.
- Kafka bootstrap: `localhost:19092`; event topic: `pharma.drug.events.v1`; key: `event_id`.
- The producer sends schema-invalid events to the DLQ before publication. Spark sends
  DataGuard-rejected events to the same DLQ with `error_stage="dataguard"` and `reason`.
  DLQ publication is at-least-once, so consumers should deduplicate where possible.
- A matcher `CONFLICT` is kept in `processed` and also written to `needs_review`; Spark does not
  change matching decisions. In the current M2 code, `CONFLICT` means distinct RxCUIs tie at the
  same score and matching level. The configured exact scores rank product candidates (0.98) above
  ingredient candidates (0.95), so the reported 31% cannot be attributed to a product-versus-
  ingredient tie based on the current implementation alone. Keep the observed outputs and inspect
  `matching_evidence` for the affected examples before changing M2; Spark parity is not the cause.

## SQL Server connection examples

For the owner's local Windows SQL Server, use Windows Authentication from native Windows PowerShell:

```text
SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes
```

Windows Authentication uses `pyodbc` and Microsoft ODBC Driver 17 or 18. `TrustServerCertificate=yes`
is included for a local development instance with a self-signed certificate; use normal certificate
validation for a deployed server. SQL Login is also supported through `pymssql`. For WSL, use SQL
Login unless Windows integrated authentication has been configured for that environment. Do not
include passwords in a ZIP, source file, screenshot, or Git commit.

## Known operating limits

- `batch_id` is tied to the Spark checkpoint. Keep the checkpoint between restarts; deleting it
  restarts batch numbering and may replace prior rows in `metrics`.
- Each micro-batch is collected on the Spark driver. The reported 20,000-row test is not a
  millions-of-rows capacity guarantee.
- The integration owner's local SQL Server has not yet been smoke-tested; run
  `scripts/verify_m5_sqlserver.py` before the final demo.
