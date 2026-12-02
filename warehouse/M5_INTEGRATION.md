# M5 streaming results in the M6 warehouse

M5 (Spark streaming) writes four tables to SQL Server, database `pharma_project`:
`processed`, `rejected`, `needs_review`, `metrics`. This update reads them into the
warehouse. The batch path (M1 staging + M2 matching + M3 quality, DuckDB) is unchanged.

```
SQL Server (M5 tables) --scripts/extract_m5.py--> data/processed/m5/m5_*.parquet --dbt--> pharma.duckdb
```

## What is new
| File | What it does |
|---|---|
| `scripts/extract_m5.py` | Reads the 4 tables with pymssql, writes Parquet. Full reload each run (M5 upserts by `event_id`, so rows can change). Never prints the connection string. |
| `scripts/make_m5_fixture.py`, `scripts/selftest_extract_m5.py` | Test fixture and self-test (no SQL Server needed) |
| `models/staging/stg_m5_*.sql` | typed views: processed, rejected, rejected_issues (one row per guard issue), needs_review, metrics |
| `models/intermediate/int_m5_events.sql` | one row per processed `event_id`; links to `dim_rxnorm` (via RxCUI) and to `fact_report_drug` (via primaryid + drug_seq) |
| `models/marts/mart_m5_*.sql` | batch summary, status summary, issue summary |
| `tests/m5_*.sql`, `models/m5.yml` | uniqueness, subset rule, status values, metric sanity |
| `airflow/dags/pharma_batch_dag.py` | new `extract_m5` task before `dbt_build` |

## Rules the models follow (from M5's code and delivery note)
- `needs_review` is a **subset of `processed`** (M5 writes CONFLICT / NEEDS_REVIEW rows to both on purpose).
  Counts come from `processed`; `needs_review` only sets the `is_needs_review` flag. No row is counted twice.
- `event_id` is unique per table. It looks like `<primaryid>-<drug_seq>`. Events M5 could not key get
  `raw-<hash>`: they stay in the data, but cannot be linked to a FAERS report (`is_raw_event_id`).
- `matched_drug_id` is the RxCUI text for a real-matcher MATCHED row, NULL for CONFLICT / UNMATCHED. It joins
  `dim_rxnorm.rxcui`. It does NOT join `dim_drug` (dim_drug is one row per name + route + dose combination,
  M5 has no route or dose). The drug row is reached through `fact_report_drug`.
- `processed_at` is UTC text (ISO-8601) written once per micro-batch; staging converts it to a timestamp.
- `issues` = JSON list of `{rule_id, field, message, severity}`; `matching_evidence` = JSON list of `{rule, detail, score}`.
- M5 never writes the guard's warnings for NEEDS_REVIEW rows (`needs_review.review_reason` is only `guard`/`match`),
  so the dashboard can show how many, not which rule.

## Setup on Windows (PowerShell, from the `warehouse` folder)
1. Install the new dependency in the same venv you already use:
   `.\.venv\Scripts\python.exe -m pip install pymssql`
   (or `pip install -r requirements.txt` again). No ODBC driver is needed for this script.
2. Create the file `warehouse\.env` (the same folder as `README.md`; it is in `.gitignore`).
   If `.env` already exists, add one line to it. For SQL login use:
   `SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=<host>,<port>;Database=pharma_project;UID=<user>;PWD=<password>;Encrypt=no`
   For your local Windows-authenticated server, use:
   `SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes`
   Windows authentication uses `pyodbc` and requires Microsoft ODBC Driver 18. SQL logins use `pymssql`.
   Do not paste this line in chat or in the group, and never commit `.env`.
3. Test the reader:
   `.\.venv\Scripts\python.exe scripts\extract_m5.py`
   Expected: `extract_m5: read from SQL Server: processed=N, rejected=N, needs_review=N, metrics=N -> ...\processed\m5`
4. Build (use the same DIR_DATA as your real run, so the new files land next to `processed\matching`):
   `$env:DIR_DATA="<your real data root>"`
   `.\.venv\Scripts\python.exe scripts\extract_m5.py`
   `dbt build --project-dir dbt/pharma_dwh --profiles-dir dbt/pharma_dwh --vars "staging_subdir: staging"`
   (run `dbt` from the venv's `Scripts` if it is not on PATH).
5. Look at the results (DuckDB): `select * from mart_m5_status_summary;`, `mart_m5_batch_summary`, `mart_m5_issue_summary`.

Test without SQL Server: `python scripts/selftest_extract_m5.py` (15 checks), or
`python scripts/make_m5_fixture.py m5.db && python scripts/extract_m5.py --sqlite m5.db`.

The sample build `scripts/run_e2e.sh` still works with no SQL Server: it creates empty typed M5 files.
In Airflow, `extract_m5` uses `--if-configured` (skips quietly only when no connection string is set anywhere;
a wrong string still fails).

## Known limits
- Tested here with a SQLite fixture and a fake pymssql, plus the full sample dbt build (175 nodes: 174 PASS, 1 expected WARN, 0 errors).
  NOT tested against a real SQL Server: the first run on your machine is the live test.
- `Encrypt=yes` is untested on M5's side too. Use `Encrypt=no` for a local server.
- M5's `batch_id` restarts at 0 if its checkpoint is deleted; `metrics` rows are then overwritten.
- When M2 ships the CONFLICT priority fix, CONFLICT counts in both the batch and streaming results will drop.
- The Streamlit dashboard has no M5 page yet; the marts are ready for one.
