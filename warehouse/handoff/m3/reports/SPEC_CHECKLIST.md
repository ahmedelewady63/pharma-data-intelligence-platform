# Member 3 against the PDF spec (pp.16-17), state at 25 Nov 2026

Legend: DONE = built and tested. PARTIAL = built, something still missing. TEAM = needs a decision or action by someone else.

## Responsibilities
| Spec item | State | Where / what is missing |
| --- | --- | --- |
| Profiling: null %, unique values, duplicates, distributions; verify contract assumptions | DONE | `cli profile`; real reports in `reports/profiling/`; answers in `reports/PROFILING_AND_CONTRACT_CHECKS.md` (NADAC indicator is `C/I`, not I/C) |
| YAML rules per source | DONE | `dataguard/rules/*.yaml`, format in `dataguard/README.md` |
| Engine for one record and for a whole table | DONE | `engine.py` (record, batch, table); `duckdb_validate.py` for big Parquet/CSV files |
| Core rules: every `nullable: false` column + seed checks (NDC 11 digits, NADAC per unit > 0, EA/ML/GM) | DONE | sync test against `contracts.yaml` |
| Seed check: abnormal drug/reaction counts flagged, not deleted | PARTIAL | rule built and tested; limit not set (TEAM: choose it; real numbers in the profiling note) |
| Status decision + Data Quality Score, documented formula in a small ADR approved by the owner | PARTIAL | built with the PDF D5 numbers; ADR 0002 written as PROPOSED (TEAM: owner approval) |
| Quarantine / incident log: original record, rule ids, reason, timestamp | DONE | Parquet tables `rejected_records`, `needs_review_records`, `incident_log` |
| Quality metrics per rule / source / run | DONE | `quality_metrics`, `quality_summary` (run_id on every row) |
| Post-match checks: match rate in match_drug, Unknown rate in dim_drug | PARTIAL | `cli post-match` done (definitions from contracts.yaml); dim_drug part runs only when M6 provides it (TEAM: M2/M6 agree who owns it so dbt tests do not duplicate) |

## Tasks (one small PR each)
All 8 PRs (`member3/profiling`, `rules-format`, `engine`, `rules-core`, `scoring`, `rejected`, `metrics`, `post-match`): NOT created.
No GitHub write was authorized. `PR_PLAN.md` lists which files belong to which PR so they can be split.

## Definition of Done
| Item | State |
| --- | --- |
| Every rule has a unique id; rules live in YAML | DONE (test) |
| Invalid records traceable; accepted vs rejected separated; no record silently deleted | DONE (tests; real run: all rejected rows kept with original record) |
| Score formula + status decision documented and approved | PARTIAL: documented; approval is the owner's |
| Same validation logic in batch and Spark (per-record and per-table functions) | PARTIAL: plain-Python record and table functions exist and a test checks batch = single; NOT run inside Spark (pyspark not tested; wiring is M5's work, parity test IT-6 needs M5 and M2) |
| Passes the same interface tests as MockDataGuard; defines NEEDS_REVIEW | DONE (`test_same_interface_cases_as_mock_guard`; NEEDS_REVIEW = warnings only; `drugname_policy` choice is the owner's, ADR decision 2) |
| Pre-flight: Python 3.11.9 venv, pytest, PyYAML; uses `record_id()` from common/interfaces.py | DONE (engine imports `record_id`; her venv runs the suite, 99 tests) |
| Technologies: dependencies in the member file, exact pins after the team install test (D11) | PARTIAL: `requirements/dataguard.txt` has lower bounds only (TEAM: pins; the suite passes with DuckDB 1.0.0, 1.5.6, 2.0.1) |
| CI installs duckdb/pyarrow | TEAM: owner edits ci.yml (tests skip in CI until then) |

## Still the leader's / team's call (not code)
FAERS duplicate (primaryid, drug_seq) keys (905,574 extra rows); `sex` P/T/I and `role_cod` DN values; implausible `event_dt` years;
RxNorm TTY list and dashed ATV codes; corrected NADAC rule lists (`C/I`, G/B/B-ANDA/B-BIO) and the NADAC date rule;
abnormal-count limits; M2 "conflict" match_method; M2/M6 post-match ownership; IT-6 with M5 and M2.
