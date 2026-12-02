# Member 6 - Data Warehouse, dbt, Airflow & Analytics

Builds the final face of the project: the approved dbt data model on DuckDB
(5 facts + 16 dimensions per A7 / ADR 0001), Airflow for the batch path,
analytics queries and the Streamlit dashboard, plus Docker Compose.

## v3 (final) - what changed since v2

- **M5 streaming results** are read from SQL Server (`pharma_project`) by `scripts/extract_m5.py`
  and modeled in dbt (`stg_m5_*`, `int_m5_events`, `mart_m5_*`). Setup and rules: `M5_INTEGRATION.md`.
- `int_m5_events` is materialized and links M5 events to `dim_report` at report grain. It does not
  scan the full 48M-row `fact_report_drug` table to build a report-level status indicator.
- **Aligned to the team's attribute mapping** (`drug_platform_attribute_mapping_nadac.xlsx`):
  - `dim_drug` grain = drugname, prod_ai, route, nda_num, dose_unit, dose_form, dose_freq.
    dose_amt stays in `fact_report_drug`. dechal / rechal / lot_num / dose_vbm are Excluded in the
    mapping, which answers Q1 below (dropped on purpose). Surrogate keys differ from v2.
  - `dim_report` gets `occp_cod`; `dim_product_us` gets `marketingcategoryname`,
    `applicationnumber`, `substancename`.
- Not run on the full real data after these two changes: the first real build is the check.

### v3.1 - aligned to the team ER diagram ("Logical Schema final v3 + NADAC")

- `sex_key` moved from `dim_patient` to `dim_report` (patient grain is now age + age_cod).
- `dim_rxnorm_ndc`: added `rxnorm_key` (FK to dim_rxnorm), `atn`, `atv`.
- `dim_rxnorm_relation`: added `rxnorm_key_1`, `rxnorm_key_2` (FKs to dim_rxnorm), `sab`.
- `dim_manufacturer`: added `labelername`.
- Open: one `Dim_RxNorm` attribute in the diagram image is unreadable; ours has rxcui, str, tty, sab, suppress. Confirm against the original file.

### v3.2 - fixes after review

- `matching/ingredients.py`: `split_ingredients` no longer splits inside a virus strain name
  (`A/CALIFORNIA/7/2009`) or on AND between two single letters (`SENNOSIDES A AND B`). This fixes
  the 2 failing tests in `test_ingredients.py`; 2 guard tests added (`pytest matching`: 39 passed).
  M2's file: the delivered `match_*.parquet` came from the old splitter and were NOT regenerated.
- Airflow/Docker: new `Dockerfile.airflow` puts the project venv (dbt, duckdb, pymssql) inside the
  Airflow image; the stock image has none of them. The DAG calls it through `PHARMA_PYTHON` /
  `PHARMA_DBT`, passes `append_env=True` (a plain `env=` dropped PATH and the SQL Server connection
  string), and `dbt_build` now creates `data/warehouse/` (a fresh checkout failed there). Checked
  with `airflow dags test` on Airflow 2.10.5 from a clean copy: 7 of 7 tasks succeeded. The Docker
  image build itself was not run (no Docker in the review environment).
- dbt YAML moved to the current generic-test syntax (`arguments:`, `config: where:`): the 33
  deprecation warnings are gone, still 175 nodes.
- `requirements-dev.txt`: provisional stand-in so `pip install -r requirements/dataguard.txt` works.
- Docs: test counts and the dim_date range corrected below.

## What is real now (v2)

- `data/sample/`: committed sample pack (M1 stand-in) for the offline demo.
  It mirrors the REAL M1 staging contract (column names and case), so the
  same dbt models read both. Regenerate with `scripts/generate_sample_data.py`.
- `data/processed/matching/`: REAL M2 matcher v1 outputs (match_drug 374,581
  rows, match_product_us 112,296, match_product_eg 25,070) plus
  matching_profile.json. Caveat from M2's handoff: match_method='conflict'
  is not in contracts.yaml yet (Q8 below).
- `data/processed/dataguard/`: REAL M3 DataGuard slim pack (quality_summary +
  quality_metrics, one `<run_id>__<source>.parquet` per staging table). The
  full M3 pack's rejected_records / incident_log / needs_review_records drop
  into the same folder layout and the dashboard picks them up automatically.
- `matching/`, `dataguard/`: M2's and M3's real source code, staged for the
  integration run. `common/` is a PROVISIONAL local stand-in for the team's
  contracts package (missing from M2's handoff); replace it when the
  contracts PR lands (Q10). `handoff/` holds both members' handoff notes.
- M1's real staging pack (staging_final.zip, ~1.1 GB) is too big to email:
  get it from the team Drive and unzip so the 11 stg_*.parquet sit in
  `$DIR_DATA/staging/`.

## Layout

```
warehouse/
  dbt/pharma_dwh/          dbt-core + dbt-duckdb project
    models/
      sources.yml          stg_* (sample/staging) + match_* (processed) Parquet sources
      staging/             typed views over the Parquet sources
      intermediate/        latest-caseversion filter, retained DRUG/REAC/OUTC, NADAC dedup
      dims/                the 16 dimensions, each with its Unknown row (key -1)
      facts/               the 5 facts, grains documented per A7.1
      marts/               dashboard-ready aggregates
    tests/                 grain, Unknown-row, Unknown-rate and row-multiplication guards
    macros/surrogate_key.sql
  scripts/
    generate_sample_data.py
    run_e2e.sh
  analytics/analytics_queries.sql
  airflow/dags/pharma_batch_dag.py
  dashboard/app.py
  docker-compose.yml, Dockerfile.airflow
  requirements.txt / requirements-dashboard.txt / requirements-dev.txt
```

## Quick start (Python 3.11.9)

```bash
cd warehouse
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
bash scripts/run_e2e.sh            # sample data + dbt build (models + tests)
```

### Windows: build from the main project data

From the repository root, install the warehouse dependencies into the project's existing virtual environment,
then run the PowerShell helper. By default it reads `data/staging` and `data/processed/...`, extracts the four
M5 SQL Server tables using the root `.env`, and writes the DuckDB file to `data/warehouse/pharma.duckdb`.

```powershell
.\.venv\Scripts\python.exe -m pip install -r .\warehouse\requirements.txt
Set-ExecutionPolicy -Scope Process Bypass
.\warehouse\scripts\run_warehouse.ps1
```

If the staging folder has another name, pass it explicitly. Use `-SkipM5Extract` only when
`data/processed/m5/m5_*.parquet` already exists:

```powershell
.\warehouse\scripts\run_warehouse.ps1 -StagingSubdir staging_generated
.\warehouse\scripts\run_warehouse.ps1 -SkipM5Extract
```

### Copy the final warehouse tables into SQL Server

The M5 stream tables are already in `pharma_project` under `dbo`. The dbt batch warehouse is built in
DuckDB; this loader copies final `dim_*`, `fact_*`, `mart_*` and `int_m5_events` tables into a separate
SQL Server schema named `dwh`. It uses the root `.env` connection string, writes in batches, and leaves
the M5 `dbo` tables untouched. Each completed shadow table replaces its prior `dwh` table only after
its row count matches.

Stop Streamlit first so it releases the DuckDB file. From the repository root, inspect the source and
SQL Server edition without writing anything:

```powershell
$env:DIR_DATA = "$PWD\data"
& .\.venv\Scripts\python.exe .\warehouse\scripts\load_dwh_sqlserver.py --check
```

The fact tables contain tens of millions of rows. Confirm the SQL Server edition and available disk
space can hold the warehouse, then load it:

```powershell
& .\.venv\Scripts\python.exe .\warehouse\scripts\load_dwh_sqlserver.py --load
```

Use `warehouse/sqlserver/analytics_queries.sql` in SSMS to query the loaded tables. This copies dbt's
finished results into SQL Server; dbt transformations still run in DuckDB.

`run_e2e.sh` leaves the warehouse at `data/warehouse/pharma.duckdb` and runs
the full sample build green: 174 of 175 nodes pass (55 models, 119 tests, 1 seed) and the single WARN is the
Unknown-rate guard on dim_drug (severity: warn, threshold pending, Q11).
Covers unique / not_null on every key, relationships on every FK, grain
checks, and the Unknown-row guard.

Dashboard:

```bash
pip install -r requirements-dashboard.txt
streamlit run dashboard/app.py     # http://localhost:8501
```

On Windows, keep the dashboard dependencies separate from the dbt environment: Streamlit 1.40 pins
protobuf below 6, while the current dbt environment requires protobuf 6 or newer. From the repo root:

```powershell
.\.venv\Scripts\python.exe -m venv .\warehouse\.venv
& .\warehouse\.venv\Scripts\python.exe -m pip install -r .\warehouse\requirements-dashboard.txt
$env:DIR_DATA = "$PWD\data"
& .\warehouse\.venv\Scripts\python.exe -m streamlit run .\warehouse\dashboard\app.py
```

Analytics queries:

```bash
duckdb data/warehouse/pharma.duckdb -readonly < analytics/analytics_queries.sql
```

Airflow + Streamlit via Docker (needs >= 8 GB Docker memory, ports 8080/8501):

```bash
docker compose up --build   # first run builds the Airflow image (a few minutes)
# Airflow UI: http://localhost:8080 (admin/admin) -> run the pharma_batch DAG
```

## Switching to real data (when the team's files arrive)

`scripts/run_e2e.sh` and the sample generator are for the sample pack only.
The generator marks its output with a `.sample_pack` file and refuses to
write into any directory that already holds Parquet without that mark, so it
cannot overwrite a real dev pack by accident. Do not point it at the team's
data. For a real-data run:

1. Stage a COPY of the dev pack under a separate data root, e.g.
   `~/pharma-real/` with `sample/` or `staging/` and `processed/matching/`
   + `processed/dataguard/` inside. Originals stay untouched.
2. Check the pack before building: filenames, columns and types against
   `dbt/pharma_dwh/models/sources.yml` and the team contracts
   (contracts/contracts.yaml wins on any conflict).
3. Build with dbt directly, no generator:
   ```bash
   export DIR_DATA=~/pharma-real
   mkdir -p "$DIR_DATA/warehouse"
   # if the pack uses staging/ instead of sample/, point the source at it:
   #   edit models/sources.yml external_location sample/ -> staging/
   dbt build --project-dir dbt/pharma_dwh --profiles-dir dbt/pharma_dwh
   ```
4. In Airflow, the `ingestion` task is the sample mock: skip or replace it
   with M1's real CLI for real runs; the dbt tasks are unchanged.

## Decisions applied

- **D4 surrogate keys:** BIGINT from a deterministic hash of the natural key
  (`macros/surrogate_key.sql`), stable across runs with no lookup-order
  issues; -1 reserved for Unknown. DuckDB hash() is stable per version, so
  duckdb/dbt-duckdb are pinned in requirements.txt. Unique tests would catch
  a collision.
- **Rule 6:** `int_faers_demo_latest` keeps the latest caseversion per caseid
  and DRUG/REAC/OUTC are filtered to the retained primaryids.
- **Rule 7:** `int_nadac_dedup` keeps one row per (NDC, effective_date),
  latest as_of_date.
- **Rule 1/2:** DRUG, REAC and OUTC stay three separate facts; reports are
  counted with COUNT(DISTINCT report_key).
- **Rule 8:** Egypt prices stay in EGP and are never mixed with USD.
- M6 is the only writer of the DuckDB file; the dashboard opens it with
  read_only=True.

## Model contract (A7 summary)

Facts: fact_report_drug (report + drug_seq), fact_report_reaction and
fact_report_outcome (factless), fact_nadac_price (NDC + effective date),
fact_eg_price (Egyptian product).

Dimensions: dim_report (hub), dim_patient, dim_sex (seed), dim_country,
dim_date, dim_reaction, dim_outcome, dim_drug, dim_rxnorm, dim_rxnorm_ndc,
dim_rxnorm_relation, dim_product_us, dim_package_us, dim_product_nadac,
dim_product_eg, dim_manufacturer. Every dimension has its Unknown row with
key -1; unmatched references point to it, records are never dropped.

## Demo script (G7, M6 part)

1. `bash scripts/run_e2e.sh` and show the green dbt build (174 PASS, 1 expected WARN, 0 ERROR).
2. Open the warehouse read-only and run the analytics queries to show
   reconciliation between staging and the warehouse.
3. Show the Airflow DAG run end-to-end (ingestion mock > guard mock >
   matching mock > dbt build > dbt test > refresh).
4. Walk the 4 dashboard pages (safety, matching, quality, cost) and point at
   the mandatory warnings banner and the RxNorm attribution line.

## Known limitations (to close in integration)

- Sample data is synthetic and tiny; the warehouse built from M1's real
  staging pack is described above ("Real-data integration run"). M3's full
  pack is still missing (Q13).
- The dashboard needs `pip install -r requirements-dashboard.txt` (Streamlit
  is only in that file, not in requirements.txt).
- The DAG is verified end to end on the sample pack with `airflow dags test` (v3.2). The Docker
  image build and `docker compose up` were not run by the reviewer; use the local demo as the
  guaranteed fallback.
- dim_date covers 1985-01-01 to 2027-12-31 (`models/dims/dim_date.sql`); dates outside it land on
  the Unknown member, so widen the spine before 2028 data arrives.
- The Airflow image gets dbt through its own venv (`Dockerfile.airflow`); the repo is still mounted
  at /opt/pharma, so the DAG, the dbt project and the data come from the mounted checkout.

## Real-data integration run (2026-11-28)

Run on the team's real packs: M1's `staging_final.zip` (1.1 GB, 11
`stg_*.parquet` + profiles), M2's real `match_drug` output and M3's real
DataGuard slim pack. The team's files were never written to: the zip was
unzipped into its own directory and the staging Parquet was symlinked into a
separate data root (`DIR_DATA=/tmp/realroot`, `--vars staging_subdir: staging`).
`run_e2e.sh` and the sample generator were never pointed at it.

What ran on real data:

- All 46 dbt models: 14 staging views, 6 intermediate tables, 16 dimensions,
  5 facts, 5 marts. `dbt run` completed with no model errors.
- All 95 data tests: 95 PASS, 0 FAIL, 0 ERROR. They were run in chunks
  because the build machine had 2 GB RAM; one `dbt test` process over the
  1.1 GB warehouse gets OOM-killed around test 23, so the suite was split by
  model. On a normal machine `dbt build` runs it in one pass.

Rows in the real warehouse:

| table | rows |
| --- | --- |
| dim_report | 12,667,152 |
| dim_drug | 3,128,178 |
| dim_package_us | 217,304 |
| dim_rxnorm_relation | 553,501 |
| dim_rxnorm_ndc | 239,060 |
| dim_product_us | 112,297 |
| dim_rxnorm | 81,621 |
| dim_patient | 27,299 |
| fact_report_drug | 48,598,967 |
| fact_report_reaction | 37,517,078 |
| fact_report_outcome | 9,203,693 |
| fact_nadac_price | 292,036 |
| fact_eg_price | 25,065 |

What did NOT run on real data:

- The Airflow DAG was not exercised against the real pack; only the local
  dbt path is verified. Its `ingestion` task is still the sample mock.
- The Streamlit dashboard was not pointed at the 1.1 GB warehouse; it is
  verified on the sample warehouse only.
- M3's full pack (`rejected_records`, `incident_log`,
  `needs_review_records`) was not transferred, so only `quality_summary` and
  `quality_metrics` are wired.
- M2's matcher was not re-run against M1's full staging; the real
  `match_drug` Parquet M2 shipped is used as delivered.
- The sample fallback was re-verified with this build: `scripts/run_e2e.sh`
  gives 141 PASS, 1 WARN, 0 ERROR (142 nodes = 46 models + 95 tests + 1 seed).
  The WARN is the Unknown-rate guard on dim_drug (severity: warn, threshold
  pending, Q11). Since the M5 models (v3): 175 nodes = 55 models + 119 tests + 1 seed,
  174 PASS, 1 WARN, 0 ERROR.

Surrogate keys (D4) changed in v2. DuckDB 1.5.6's `hash()` returns the same
value for some similar long strings: 13 pairs of dim_drug's 3.1M natural-key
combinations collided and broke `unique_dim_drug_drug_key`. Widening the
modulus did not help, which showed the collision was in `hash()` itself.
`macros/surrogate_key.sql` now derives keys from
`md5_number_lower(concat_ws('|', ...)) % 9223372036854775807`, which is
uniform at this scale. Any warehouse built by an earlier version must be
rebuilt; the keys are not comparable across the change.

## Open contract questions for the team (v2)

Places where the delivered packs did not match the written contract, and what
this build does until they are answered. None of them blocks the sample demo.

M1 (staging pack)

- **Q1.** `stg_faers_drug` has no `dechal`, `rechal`, `lot_num` or
  `dose_vbm` column. dim_drug's natural key includes all four, so the build
  coalesces them to `'<NULL>'`: the key is stable but coarser than A7
  assumes. Were those four dropped on purpose?
- **Q2.** `stg_ndc_product` has no `product_id`; `productndc` is the only
  product identifier in the pack, and dim_package_us joins packages to
  products on `product_id`. Is `productndc` the agreed join key, or will the
  pack carry `product_id`?
- **Q3.** The RxNorm staging files use uppercase column names (`RXCUI`,
  `SAB`, `TTY`, `STR`, `SUPPRESS`; `RXCUI`, `ATN`, `SAB`, `ATV`; `RXCUI1`,
  `REL`, `RXCUI2`, `RELA`, `SAB`) while FAERS, NDC, NADAC and the Egypt pack
  are lowercase. Is that case difference part of the contract? The staging
  models are case-sensitive to it.
- **Q4.** Is `staging_final.zip` a single latest snapshot per table, or will
  M1 ship dated partitions? The build assumes one snapshot.
- **Q5.** The zip carries a `rejects/` directory (one file for
  `stg_rxnorm_relation` in this drop). Should the warehouse load rejects as a
  quality input, or is that M1's internal artifact?

M2 (matcher)

- **Q6.** Confirmed grains in the delivered outputs: `match_drug` is one row
  per raw (`drugname`, `prod_ai`), `match_product_us` keys on `productndc`,
  `match_product_eg` keys on `commercial_name_en`. Are all three stable for
  the final drop?
- **Q7.** `evidence` is absent from M2's batch outputs although the contract
  lists it. The staging view emits NULL. Will M2 export it, and in what shape?
- **Q8.** `match_method = 'conflict'` (8,971 rows in the real output) is not
  in `contracts.yaml`'s enum. The build maps it to `match_status = 'CONFLICT'`.
  Confirm the enum value and that the mapping is right.
- **Q9.** `match_score` is on a 0 to 1 scale in the real output (0.81 to 0.98
  observed; `none` rows are 0.0). Is that fixed, or can a drop use 0 to 100?
  The column is cast to DOUBLE and used as `confidence`.
- **Q10.** The `common/` contracts package that M2's code imports is missing
  from the handoff. The `common/` folder here is a provisional stand-in;
  replace it with the contracts PR before the integration branch merges.
- **Q12.** 165 normalized (`drugname`, `prod_ai`) keys sit on two or more raw
  rows (spelling variants). The staging view keeps one deterministic row per
  normalized key (matched first, then highest score) so the FAERS join cannot
  multiply. M2 should emit unique normalized keys upstream.

M3 (DataGuard)

- **Q11.** No Unknown-rate threshold is specified for dim_drug. The
  `unknown_rate_dim_drug` test ships with `severity: warn`. What rate should
  fail the build?
- **Q13.** Only `quality_summary` and `quality_metrics` were transferred.
  Will the full pack (`rejected_records`, `incident_log`,
  `needs_review_records`) ship? The dashboard reads them from the same
  `processed/dataguard/<table>/` layout if present.
