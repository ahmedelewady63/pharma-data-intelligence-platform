# dataguard (Member 3 role)

Profiling, validation rules, quality score, rejected records and incident log.

- Input: any staging table or event, plus its source name.
- Output: `ValidationResult` (see `common/interfaces.py`), rejected-records file, incident log,
  quality metrics, profiling reports.
- Rules are data (YAML), not code.

## Modules

| File | What it does |
| --- | --- |
| `duckdb_profile.py` | Profiling with DuckDB SQL on CSV or Parquet files |
| `profiling.py` | Same checks on in-memory rows (used by tests and small data) |
| `rules.py` | Reads and checks the YAML rule files in `dataguard/rules/` |
| `engine.py` | `RuleDataGuard`: `validate` (one record), `validate_batch` and `validate_table` (whole table) |
| `scoring.py` | Status decision and quality score (numbers are a proposal, see below) |
| `parquet_out.py` | Parquet outputs under `processed/dataguard/` |
| `outputs.py` | Same outputs as JSON Lines and CSV (`--format jsonl`) |
| `observations.py` | Seed-check observation metrics |
| `post_match.py` | Match rate and Unknown rate helpers (in-memory rows) |
| `duckdb_validate.py` | `validate` on a Parquet or CSV file, same YAML rules run as SQL in DuckDB (for big tables) |
| `post_match_file.py` | `post-match`: match rate, per-method shares and Unknown rate from files |
| `quality_report.py` | `report`: Markdown report from the output tables |
| `cli.py` | `profile`, `validate`, `post-match`, `report` and `observe` commands |

## Rules format

One YAML file per source in `dataguard/rules/`. The source name is the staging table name
(`stg_nadac`, `stg_faers_drug`, ...), or `faers` for streaming events.

```yaml
source: stg_nadac
id_fields: ['ndc', 'effective_date']   # optional: names a record in logs
rules:
  - id: stg_nadac.ndc.digits11         # unique across all files
    field: ndc
    type: regex                        # see the table below
    severity: error                    # error | warning
    pattern: '^\d{11}$'
```

| type | extra keys | checks | scope |
| --- | --- | --- | --- |
| `not_null` | none | value is not None or blank | one record |
| `regex` | `pattern` | value matches (search) | one record |
| `range` | `min`, `max`, `min_exclusive` | value is a number inside the range | one record |
| `set_in` | `values` | value is one of the list | one record |
| `referential` | `reference` | value is in reference data passed in by the caller | one record |
| `date` | none | value parses as a date (YYYY-MM-DD or M/D/YYYY) | one record |
| `date_range` | `min`, `max` (at least one), optional `formats` | parsed date is inside the date bounds; `today` is dynamic | one record |
| `date_order` | `not_after` (other field) | field is not later than the other date field | one record |
| `unique` | `fields` (list) | no repeated key; the first row passes, later copies fail | table only |
| `max_group_size` | `key`, `max` (may be `null` = not set, rule skipped) | a key value does not appear more than `max` times | table only |

A missing value is only checked by `not_null`; the other rules skip it. `unique` and
`max_group_size` need the whole table, so `validate(record)` skips them and
`validate_batch(records)` runs them. A `referential` rule is skipped (and listed as skipped)
when its reference data is not supplied.

Every `nullable: false` column in `contracts/contracts.yaml` has a `not_null` rule. A test keeps
the two in sync. NADAC pharmacy-type and classification values are checked in warning mode
against values observed in the source data. Group-size warnings use the profile-informed limit
of 100 for FAERS drugs and reactions.

## Proposed rules and the drugname policy

A rule with `status: proposed` is not contract-derived. It is loaded and listed but does not
run unless asked: `RuleDataGuard(enable_proposed=True)` (all) or a list of rule ids; CLI
`--include-proposed` or `--enable-rule ID`. A run lists the proposed rules it left off.

Empty `drugname` in a FAERS event is ACCEPTED by default, because `contracts.yaml` and
`event_schema.json` say it is nullable and that is the policy selected in the team handoff. The
explicit `RuleDataGuard(drugname_policy="accept" | "review" | "reject")` and CLI
`--drugname-policy` options remain available for another integration contract.

## Status and quality score

Uses the starting values in decision D5 of the project PDF. The values are centralized in
`scoring.py` so the team can tune them consistently if later evaluation calls for it.

- Record status: any `error` rule fails -> `REJECTED`. Only `warning` rules fail -> `NEEDS_REVIEW`.
  No failures -> `ACCEPTED`. (`MockDataGuard` never returns `NEEDS_REVIEW`; this guard does.)
- Record score: `100 - 25 * (errors) - 5 * (warnings)`, never below 0.
- Table score: pass rate per quality dimension, weighted completeness 30, validity 30,
  uniqueness 20, consistency 20. A dimension with no checks is left out and the weights are
  rescaled. `not_null` is completeness; `regex`, `range`, `set_in` are validity; `unique` is
  uniqueness; `referential` and `max_group_size` are consistency.

The constants are at the top of `scoring.py`.

## Outputs

Default folder: `DATA_DIR/processed/dataguard/` (`DATA_DIR` from `.env`, default `./data`).
Parquet, one file per run and source: `<table>/<run_id>__<source>.parquet`. A run never
overwrites another, so the folders are the history. No record is deleted.

| table | content |
| --- | --- |
| `rejected_records`, `needs_review_records` | original record (JSON text), record id, rule ids, reasons, timestamp, run id |
| `incident_log` | one row per failed rule |
| `quality_metrics` | per run, source and rule: checked, failed, not applicable, pass rate |
| `quality_summary` | per run and source: counts per status, table score, skipped rules and why |
| `profiling_reports` | per column: missing, distinct, min, max, top values |
| `quality_observations` | numbers to watch between quarters (see below) |

`--format jsonl` writes the older JSON Lines and CSV files instead (appended per run).
A rule that could not run (no limit set, no reference data, whole-table rule on one record) is
listed under `skipped_rules` with the reason and is not counted as passed.

## Observation metrics

From `dataguard_seed_checks`: report-count difference between drug and reac, outcome coverage,
multi-ingredient rate (you must give the separator; the contract does not name it), drugname
separator rate, NADAC ndc found in RxNorm and in ndc_package (dashed codes converted to 11
digits). They are numbers to watch, not pass/fail rules.

## Run it

Install, then run from the repository root with the project's Python:

    pip install -r requirements/dataguard.txt
    python -m dataguard.cli profile data/sample/nadac.csv --source stg_nadac --key ndc,effective_date
    python -m dataguard.cli validate data/sample/nadac.csv --source stg_nadac
    python -m dataguard.cli observe --drug drug.csv --reac reac.csv --outc outc.csv --separator ";"

Big tables (Parquet, for example the real FAERS staging files) use the DuckDB engine,
which is chosen automatically for `.parquet`. Referential rules need the parent table as a file:

    python -m dataguard.cli validate stg_faers_drug.parquet --source stg_faers_drug --reference stg_faers_demo.primaryid=stg_faers_demo.parquet
    python -m dataguard.cli post-match --match-drug match_drug.parquet --run-id RUN
    python -m dataguard.cli report --name my_report

Post-match numbers: `match_drug.match_rate` = rows with a non-empty RXCUI / all rows (contracts.yaml);
per `match_method` shares; `dim_drug.unknown_rate` = rows with `rxnorm_key` -1 / all rows, only
when a dim_drug file is given (M6 has not built it yet). Who owns these checks (M2/M6) is still
a team decision.

Limits of the DuckDB engine (tested row by row against the Python engine): message wording is
not identical; a rule on a source with no rules is an error; the DuckDB memory limit is 1 GB
(`memory_limit=` argument) and it spills to the temp folder. Measured on Linux only, not on Windows.

The real staging profile supports a warning limit of 100 rows per FAERS report for both drugs
and reactions. This sends unusual large groups to `NEEDS_REVIEW`; it does not remove them.
NADAC enum checks accept the observed CMS values (`C/I` and `B`, `G`, `B-ANDA`, `B-BIO`) and
send unexpected values to review. The batch Airflow DAG profiles only when
`DATAGUARD_PROFILE=1`; full profiles scan every source and can take substantial time.

In the batch DAG, the run id is shared across source validation outputs. FAERS child records
are checked against DEMO after excluding DEMO rows rejected by DataGuard. Matching consumes
the same run's rejection files and filters only rejected input rows; accepted and review rows
remain eligible. The matcher outputs are then validated and included in a run-specific report.
Missing optional `event_dt` remains allowed; an invalid or out-of-range non-empty event date is
written to Member 1's existing FAERS reject CSV and the report plus its child rows are excluded
from staging.

See `COVERAGE.md` for what is done against the PDF and `docs/decisions/0002-*.md` for the
decisions that are not Member 3's to make.
