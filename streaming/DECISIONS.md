# Streaming (M5) - decisions and open items

Written 2026-11-29 (updated: Kafka source, PostgreSQL, DLQ). Every decision below is provisional until the team confirms it.
"Why" is the reason it was chosen; "Change if" says what would make us revisit it.

## Decisions
| # | Decision | Why | Change if |
|---|---|---|---|
| D1 | Spark input schema written by hand (`streaming/schema.py`, 27 fields) and tested against `contracts/event_schema.json` | Streaming file sources need an explicit schema; hand-written is explicit, reviewable and explainable | the contract changes (the test will fail and say which field) |
| D2 | Dates (`event_dt`, `fda_dt`, `produced_at`) are read as strings | A bad date cast to `DateType` becomes null silently and the evidence is lost; DataGuard should judge it | M3 asks for typed dates |
| D3 | All fields `nullable=True` | Validation is DataGuard's job; if Spark dropped bad rows first they would never reach `rejected` | never |
| D4 | `foreachBatch` + collect each micro-batch to plain dicts, then call the shared `DataGuard` / `DrugMatcher` classes | The interfaces use dict batches and the PDF requires the same classes in batch and streaming; no second matching algorithm in Spark | batches become too big for driver memory (not load tested) |
| D5 | (superseded by D15/D16 for the default; still the fallback) Output sink = SQLite file (`DATA_DIR/processed/streaming/streaming.db`), tables processed / rejected / needs_review / metrics, `INSERT OR REPLACE` keyed by `event_id` | Instructor wants results in a database, not Parquet; upsert by `event_id` makes restarts idempotent | the team picks another database: replace `SqliteSink`, keep `write(table, rows)` |
| D6 | `matching_evidence` and `issues` are stored as JSON strings | Works in any database and keeps the full evidence | M6 wants separate evidence columns |
| D7 | `DataGuard.validate(source=...)` always receives `"faers"` | Events are FAERS-shaped and the guard then also checks `drug_seq`; with `"SYNTHETIC"` it would skip it | M3's real guard expects other source names |
| D8 | Duplicates: dropped inside a micro-batch (first wins) and counted in metrics; across batches the upsert overwrites | Simple, idempotent, no extra state | duplicates must be reported across batches |
| D9 | Event without `event_id` gets key `raw-<hash of its text>` (same text, same key, so a replay does not create a new row) | Every output row must have an `event_id` (PDF) | never |
| D10 | Malformed JSON line (or a field with the wrong type): the original text is kept in `rejected.raw_record`; DataGuard rejects it | The evidence is not lost; it can be inspected or replayed | never |
| D11 | Routing for `needs_review` is tested with small test doubles | `MockDataGuard` never returns NEEDS_REVIEW and `MockDrugMatcher` is always UNMATCHED | real components are wired |
| D12 | `--once` = process everything available then stop (initial load); without it a 5-second trigger runs continuously (incremental). Checkpoint dir = `SPARK_CHECKPOINT_DIR` | Maps to "initial load" and "incremental" | the instructor means something else |
| D13 | Test events are synthetic and live in `streaming/sample_events.py`, not in `data/sample/` | `data/sample/` belongs to the Kafka member | - |
| D14 | Spark tests skip themselves when pyspark is missing | CI installs `requirements-dev.txt` only | CI also installs `requirements/streaming.txt` |
| D15 | Default database = PostgreSQL (Docker), chosen with `DATABASE_URL`; SQLite stays as the zero-setup fallback. Same `write/count/known_ids` interface, same upsert idea | Real database for M6/dbt/Airflow to read, concurrent readers, `ON CONFLICT` upsert; SQLite is a single-file demo DB | the instructor or M6 wants SQL Server / other: add one more sink class |
| D16 | Delivery to the team = one zip with the files; the teammate who owns git adds them | Reem cannot reach the team and has no merge rights | PR #12 style delivery is approved |
| D17 | Kafka source: `--source kafka`, `startingOffsets=earliest` (only for the first start; after that the checkpoint decides), message key ignored | Replays the topic as the "initial load"; the key is only for partitioning, `event_id` is inside the value (Q18) | the team wants key-based logic |
| D18 | Kafka messages are parsed in Python (`parse_kafka_frame`), not `from_json` | A bad message must not disappear: its text goes to `rejected.raw_record` and the DLQ | batches too big for the driver |
| D19 | Spark also publishes rejected events to the DLQ topic (same envelope as the producer, `source_name = spark-streaming`). Delivery is at-least-once: after a crash the same DLQ message can appear twice; database tables stay exact | PDF says rejected events go to the DLQ; the producer only DLQs events that fail the JSON schema, not DataGuard rejections | Q5: the Kafka owner wants to be the only DLQ writer |
| D20 | Metrics gain `already_seen_rows` (events already in the database before this batch = replay) and `duration_ms` | Makes replay visible instead of silent; per-micro-batch metrics are in the PDF | never |
| D21 | Kafka connector `spark-sql-kafka-0-10_2.12:<pyspark version>` is added only for `--source kafka` | Must equal the Spark version; the file source then works offline | Spark version changes (it follows automatically) |

## Verified by running (2026-11-29, on the author's machine)
- File source: 8 lines -> processed 2 / rejected 5 / needs_review 0 / metrics 1; a restart and a deleted checkpoint create no duplicate rows (SQLite and PostgreSQL).
- Kafka source: Spark 3.5.9 with connector 3.5.9 read the Kafka 4.2.2 broker (teammate's compose): input 8, duplicate 1, processed 2, rejected 5. The malformed line is kept in `rejected.raw_record`.
- DLQ: 5 messages arrived in `pharma.drug.events.dlq.v1`, all with `source_name = spark-streaming`.
- Real `kill -9` between batches, then restart with the same checkpoint: no loss, no duplicates (7 rows as expected).
- ruff clean, pytest 30 passed (with PostgreSQL running).

## Known limits
- The `kill -9` happened between batches, not in the middle of a batch. A crash in the middle of a write is covered only by the simulated test `test_crash_then_restart_loses_nothing`.
- DLQ delivery is at-least-once; its `error` field is a JSON string inside JSON.
- If the checkpoint is deleted, `batch_id` restarts at 0 and old `metrics` rows are overwritten.
- Each micro-batch is collected to the driver; no load test.
- Extra fields are dropped silently; dates are read as strings (D2).
- Spark reads only the Kafka message value; the key is ignored (Q18).
- The mocks never return NEEDS_REVIEW or MATCHED, so those routes are tested only with test doubles (D11).

## Not done yet
- Real M2 / M3 components: `build_components("real")` raises NotImplementedError until integration.
- IT-6 (batch/stream parity on ~200 records) and IT-10 (clean-clone run of this version).
- A load test and a check of the Spark UI on port 4040.
- Database choice (Q1) and the contract update with M6 (Q2) need the team.

## Open questions
Q1 which database (D15 is our pick: PostgreSQL); Q2 will M6 read from it; Q5 who writes the DLQ (D19 provisional); Q3 meaning of "2 pipelines Kafka"; Q4 meaning of incremental / initial load (we mapped it to `--once` vs continuous); Q6 Kafka teammate deliverables; Q7 Kafka partitions/retention (the pair Kafka 4.2.2 + connector 3.5.9 worked in our test); Q15 what "Spark finished" means; Q17 `source` value the real DataGuard expects; Q18 message key `event_id` (producer) vs `primaryid` (PDF).

## Run
See `streaming/RUN_GUIDE.md`.

## Real matcher check (member 2's RxNormMatcher)
Measured 2026-11-29 with `--components real-matcher` on `stg_rxnorm_concept.parquet` (141,074
concepts) and `stg_rxnorm_relation.parquet` (553,500 relations) from `staging_final`:
the Spark pipeline gives the same result as calling the matcher directly.

| drugname | prod_ai | result |
|---|---|---|
| ACETAMINOPHEN | - | CONFLICT, no RXCUI, 0.98 |
| ACETAMINOPHEN | ACETAMINOPHEN | CONFLICT, no RXCUI, 0.98 |
| TYLENOL | ACETAMINOPHEN | MATCHED 161, 0.95 |
| AMOXICILLIN | AMOXICILLIN | CONFLICT, no RXCUI, 0.98 |

Evidence says the name matched many SCD concepts with the same normalized key (for example
"acetaminophen 120 MG Rectal Suppository"). Question for member 2: is CONFLICT for a plain
ingredient name intended? (Q19). Streaming does not change the result. A CONFLICT row goes to
`processed` and to `needs_review` (reason "match"), as the routing rules say.
`--components real` uses the integrated real DataGuard and matcher packages.

## Real components and SQL Server (update 2026-11-29, afternoon)
| # | Decision | Why | Change if |
|---|---|---|---|
| D22 | Target database = SQL Server, chosen by the integration owner. `SqlServerSink` supports SQL Login via pymssql and Windows Authentication via pyodbc + Microsoft ODBC Driver 17/18. PostgreSQL and SQLite stay supported. D15 is superseded | The owner's local machine uses Windows Authentication | the team picks another database |
| D23 | `--components real` = member 3 `RuleDataGuard(drugname_policy="accept")` + member 2 `RxNormMatcher`, both imported from their own packages (not copied into our folder) | Follows `dataguard/M5_INTEGRATION.md` (member 3) and the one-flag rule | member 3 changes the policy or the constructor |
| D24 | DLQ messages from Spark carry `error_stage = "dataguard"` and `reason` | Requested by the integration owner to tell the producer and Spark stages apart | the DLQ format is unified differently |

Measured with the real guard and real matcher on the 8-line demo: processed 4, rejected 3, needs_review 2
(the mock guard gives processed 2, rejected 5). The difference is the two events with an empty
`drugname`: the integrated real guard accepts them under the agreed `drugname_policy="accept"`.

## Parity check (IT-6, direct call vs Spark), measured 2026-11-29
200 random real FAERS drug rows from `stg_faers_drug` (49,504,541 rows). The real RuleDataGuard
and RxNormMatcher called directly give the same status, RXCUI, confidence and evidence as the
streaming pipeline (`--components real`): PARITY OK. Result mix: MATCHED 125, CONFLICT 62,
NEEDS_REVIEW 3, UNMATCHED 10, rejected 0. This shows Spark does not change the result. It does
not show the matcher is correct, and it is not a comparison with member 2's batch output.
About 31% CONFLICT on this sample is a question for member 2 (the sample is random, not stratified).

## Load test and real kill test, measured 2026-11-29
Real guard + real matcher, file source, SQLite target, one machine.
- 20,000 real FAERS events: 19.4 s including startup (about 1,000 rows/s); processed 20,000,
  needs_review 5,896 (about 29.5%), rejected 0.
- `kill -9` during a batch (after `batch_start`, before `batch_done`): tables were empty right
  after the kill; after restarting with the same checkpoint: processed 20,000, needs_review 5,896.
  The batch is replayed whole, nothing lost, nothing duplicated.
Limits: not Kafka, not SQL Server; the 20,000 events were ONE batch collected to the driver, so
this says nothing about millions of rows. Scripts: `parity_check.py`, `load_test.py` (not in the repo).

## SQL Server connection (decision of the integration owner)
`SQLSERVER_CONNECTION_STRING` (ODBC text) is read from the environment or `.env`; `DATABASE_URL`
wins if both are set. SQL Login uses pymssql; Windows Authentication uses pyodbc and an installed
Microsoft ODBC Driver 17/18. Tested against SQL Server 2022 in Docker; the owner's local server
still needs a smoke test.
