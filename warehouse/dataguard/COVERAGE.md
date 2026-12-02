# DataGuard coverage against the PDF (Member 3, pp.16-17, 26, 30, 35)

Done = built and tested here. Needs approval = a decision that is not Member 3's to make.
Not done = missing work that does not need approval. The 11 real staging tables from the team Drive file were validated and profiled (see the real-staging report);
the group-size limits and the proposed NADAC rules are still not confirmed by the leader.

| PDF item | State | Where |
| --- | --- | --- |
| Profiling with DuckDB SQL (null %, distinct, duplicates, distributions) | Done; run on all 11 real tables (reports in `reports/profiling/`, answers in `reports/PROFILING_AND_CONTRACT_CHECKS.md`) | `duckdb_profile.py`, `cli profile` |
| YAML rule file per source, 6 rule types + `date`, `date_order` | Done | `rules.py`, `rules/*.yaml`, README |
| Every rule has a unique id | Done, tested | `test_dataguard_rules.py` |
| Rule engine: one record (streaming) and whole table (batch) | Done | `engine.py` |
| Every `nullable: false` column becomes a rule | Done, sync test | `test_not_null_rules_match_contracts_yaml` |
| Seed checks: NDC 11 digits, per unit > 0, EA/ML/GM, OTC, dates, unique keys, referential | Done | `rules/stg_nadac.yaml` etc. |
| Seed check: abnormal drug and reaction counts flagged, not deleted | Rule built, limit NOT SET | needs approval: limit after profiling (ADR decision 3) |
| Seed check: report counts drug vs reac, outcome %, multi-ingredient %, drugname "/" %, NADAC ndc in RxNorm and ndc_package | Done as observation metrics | `observations.py`, `cli observe` |
| Status decision + score formula | Built with the PDF D5 numbers | `scoring.py` |
| ADR approved by the owner | Written as PROPOSED, not approved | needs approval: `docs/decisions/0002-...md` |
| Rejected + incident log, original record, rule ids, reason, time, no deletion | Done | `parquet_out.py`, `outputs.py` |
| Quality metrics per rule, source and run | Done | `quality_metrics` table |
| Output format Parquet in `DATA_DIR/processed/dataguard/` | Done (JSONL/CSV kept as `--format jsonl`) | `parquet_out.py` |
| Post-match checks (match rate, Unknown rate) | Done: `cli post-match` on files, definitions from contracts.yaml; dim_drug part runs only when M6 gives the file | needs approval: M2/M6 split and who runs it |
| Validate Parquet / large tables | Done: `duckdb_validate.py`, parity-tested against the Python engine | tested on Linux only |
| Quality report | Done: `cli report` (Markdown) | |
| Same logic in batch and Spark | Plain dict functions; no Spark wiring; NOT run in Spark | M5's work; IT-6 parity with M5/M2 |
| Passes the same interface tests as `MockDataGuard`, and defines NEEDS_REVIEW | Done with `drugname_policy="reject"`; the default policy accepts an empty drugname, as the contract allows | `test_same_interface_cases_as_mock_guard`, `test_drugname_policy` |
| `dataguard/README.md` with the formula | Done | `README.md` |
| Dependencies in the member file, exact pins after install test (D11) | Lower bounds only | needs approval: team pins after install-together test on 3.11.9 |
| Eight small PRs (branch `member3/<task>`, about 400 lines each) | NOT done: the code is one block | needs a plan: split into PRs with the leader; no push without approval |
| `faers.drugname` nullable vs interface test | Default `accept` (contract); `review`/`reject` are an explicit, tested policy choice | needs approval (ADR decision 2) |
| Non-contract checks (NADAC pharmacy indicator, classification) | Written as `status: proposed`, off by default | needs approval after profiling real data |
| CI installs duckdb/pyarrow | Tests skip in CI until it does | needs approval (owner edits ci.yml) |
