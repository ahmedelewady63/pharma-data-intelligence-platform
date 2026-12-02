# M5 integration decisions to share with the team

These are the integration owner's decisions for the current handoff. They describe the checked-in
contracts and implementation; they do not claim that another member has separately approved them.

## M2 — Matcher and `CONFLICT`

Keep the current M2 matching behavior for this integration. Spark is passing the MatchResult through;
it is not creating the reported `CONFLICT` statuses. In the checked-in matcher, a conflict is
emitted when different RxCUIs tie at the same score and match level. The configured exact scores
rank product terms (0.98) above ingredient terms (0.95), so a product-versus-ingredient tie does
not explain those conflicts in this code. Review `matching_evidence` for the reported
ACETAMINOPHEN and AMOXICILLIN records before changing priorities. M5 parity remains valid for the
current M2 output: 125 MATCHED, 62 CONFLICT, 3 NEEDS_REVIEW, and 10 UNMATCHED.

## M3 — DataGuard input

Use `source="faers"`. Keep `drugname_policy="accept"`: the shared event contract permits a null
`drugname`, and the project decision is to accept it. Other DataGuard validation still applies.

## M6 — SQL Server tables

Target SQL Server database: `pharma_project`. M5 creates the tables; M6 reads the following
columns. `CONFLICT` and `NEEDS_REVIEW` remain in `processed` and are also copied to `needs_review`.

- `processed`: `event_id`, `original_drug_name`, `match_status`, `matched_drug_id`,
  `confidence_score`, `matching_evidence`, `quality_status`, `processed_at`, `batch_id`.
- `rejected`: `event_id`, `drugname`, `quality_status`, `issues`, `raw_record`, `processed_at`,
  `batch_id`.
- `needs_review`: `event_id`, `original_drug_name`, `review_reason`, `match_status`,
  `quality_status`, `processed_at`, `batch_id`.
- `metrics`: `batch_id`, `input_rows`, `duplicate_rows`, `already_seen_rows`, `processed_rows`,
  `rejected_rows`, `needs_review_rows`, `duration_ms`, `processed_at`.

The upsert key is `event_id` for the first three tables and `batch_id` for `metrics`.

## Leader — SQL Server connection

Use Windows Authentication for the integration owner's local Windows SQL Server. Put this in the
untracked `.env` file:

```text
SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes
```

Leave `DATABASE_URL` blank so the pipeline uses `SQLSERVER_CONNECTION_STRING`. This requires
Microsoft ODBC Driver 17 or 18 and the Windows account must have access to `pharma_project`. SQL
Login also remains supported. Never put credentials in Git or the delivery ZIP.

## M4 — Kafka port

Use `localhost:19092` from the host machine. The Compose host mapping defaults to port `19092`, and
`.env.example` and the M5 run guide use the same value. If that port is occupied, set
`KAFKA_HOST_PORT` consistently in the local environment and point the producer, Spark, and consumer
to the selected port.

## DLQ ownership

M4's producer validates the shared Kafka event schema and sends schema-invalid records to
`pharma.drug.events.dlq.v1`. M5 sends records rejected by DataGuard to that same topic with
`error_stage="dataguard"` and a `reason`. Delivery is at-least-once, so a downstream reader should
deduplicate when needed.
