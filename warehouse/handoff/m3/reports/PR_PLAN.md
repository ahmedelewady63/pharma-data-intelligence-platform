# How to split the work into the 8 small PRs (plan only, nothing was created or pushed)

Order and branches follow PDF p.16. Each PR carries its tests. Run `make test` and `make lint` before each.

1. `member3/profiling`: `dataguard/profiling.py`, `duckdb_profile.py`, `tests/test_profiling.py`, `tests/test_dataguard_duckdb_parquet.py`, `tests/test_dataguard_profile_numeric.py`
2. `member3/rules-format`: `dataguard/rules.py`, README rules-format section, `tests/test_dataguard_rules.py` (README first, before rule 20)
3. `member3/engine`: `dataguard/engine.py`, `dataguard/duckdb_validate.py`, `tests/test_dataguard_engine.py`, `tests/test_dataguard_duckdb_validate.py`
4. `member3/rules-core`: `dataguard/rules/*.yaml`, `dataguard/observations.py`, `tests/test_dataguard_observations.py`
5. `member3/scoring`: `dataguard/scoring.py`, `docs/decisions/0002-...md` (owner-only folder, owner must approve), README score section
6. `member3/rejected`: `dataguard/parquet_out.py`, `dataguard/outputs.py`, `tests/test_dataguard_outputs.py`
7. `member3/metrics`: quality metrics/summary parts of `parquet_out.py` (split from PR 6), `dataguard/quality_report.py`
8. `member3/post-match`: `dataguard/post_match.py`, `dataguard/post_match_file.py`, `tests/test_dataguard_post_match_report.py`
Shared: `dataguard/cli.py`, README.md, COVERAGE.md and `requirements/dataguard.txt` land with the first PR that needs each change.
The files are written as one block today (about 2,500 lines of code plus 1,200 of tests); splitting by file as above gives PRs of uneven size, so some need trimming to about 400 lines.
