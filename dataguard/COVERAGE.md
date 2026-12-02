# DataGuard coverage against the PDF (Member 3, pp.16-17, 26, 30, 35)

This table tracks the current Member 3 implementation against the project PDF. Some PDF/team
items remain integration or environment checks; those are called out explicitly below.

| PDF item | State | Where |
| --- | --- | --- |
| Profiling with DuckDB SQL (null %, distinct, duplicates, distributions) | Done; real-staging findings are summarized in `reports/dataguard/PROFILING_AND_CONTRACT_CHECKS.md` | `duckdb_profile.py`, `cli profile` |
| YAML rule file per source, including date ranges | Done | `rules.py`, `rules/*.yaml`, README |
| Every rule has a unique id | Done, tested | `test_dataguard_rules.py` |
| Rule engine: one record (streaming) and whole table (batch) | Done | `engine.py` |
| Every `nullable: false` column becomes a rule | Done, sync test | `test_not_null_rules_match_contracts_yaml` |
| Seed checks: NDC 11 digits, per unit > 0, EA/ML/GM, OTC, dates, unique keys, referential | Done | `rules/stg_nadac.yaml` etc. |
| Seed check: abnormal drug and reaction counts flagged, not deleted | Active warning threshold 100 for drugs and reactions; rows remain available and route to `NEEDS_REVIEW` | Profile-informed YAML rules |
| Seed check: report counts drug vs reac, outcome %, multi-ingredient %, drugname "/" %, NADAC ndc in RxNorm and ndc_package | Done as observation metrics | `observations.py`, `cli observe` |
| Status decision + score formula | Built with the PDF D5 numbers | `scoring.py` |
| Status decision + score formula owner approval | Implementation uses the PDF D5 score values; formal team sign-off remains a project decision | `scoring.py` |
| Rejected + incident log, original record, rule ids, reason, time, no deletion | Done | `parquet_out.py`, `outputs.py` |
| Quality metrics per rule, source and run | Done | `quality_metrics` table |
| Output format Parquet in `DATA_DIR/processed/dataguard/` | Done (JSONL/CSV kept as `--format jsonl`) | `parquet_out.py` |
| Post-match checks (match rate, Unknown rate) | Done: `cli post-match` on files, definitions from contracts.yaml; dim_drug part runs only when M6 gives the file | needs approval: M2/M6 split and who runs it |
| Validate Parquet / large tables | Done: `duckdb_validate.py`, parity-tested against the Python engine | tested on Linux only |
| Quality report | Done: `cli report` (Markdown) | |
| Same logic in batch and Spark | Python rule engine is available to M5; integration parity remains an M5/IT-6 verification | M5's Spark wiring |
| Passes the same interface tests as `MockDataGuard`, and defines NEEDS_REVIEW | Done with `drugname_policy="reject"`; the default policy accepts an empty drugname, as the contract allows | `test_same_interface_cases_as_mock_guard`, `test_drugname_policy` |
| `dataguard/README.md` with the formula | Done | `README.md` |
| Dependencies in the member file, exact pins after install test (D11) | Lower bounds only | needs approval: team pins after install-together test on 3.11.9 |
| Eight small PRs (branch `member3/<task>`, about 400 lines each) | NOT done: the code is one block | needs a plan: split into PRs with the leader; no push without approval |
| `faers.drugname` nullable vs interface test | Default `accept` (contract/team handoff); `review`/`reject` remain explicit tested options | `engine.py`, `faers.yaml` |
| Non-contract checks (NADAC pharmacy indicator, classification) | Active warning checks use observed values (`C/I`; `B`, `G`, `B-ANDA`, `B-BIO`) | `rules/stg_nadac.yaml` |
| Batch Airflow passes rejections to Matching | Done: run id links per-source validation, child reference checks, exact row filtering, output validation and report | DAG, `matching/run.py`, `matching/pipeline.py` |
| FAERS event dates outside accepted range | Rejected into existing M1 reject CSV; whole report and child rows are excluded from staging | `ingestion/faers.py`, `rules/stg_faers_demo.yaml` |
| CI installs duckdb/pyarrow | Tests skip in CI until it does | needs approval (owner edits ci.yml) |
