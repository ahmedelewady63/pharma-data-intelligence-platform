# Airflow integration for the real project data

This overlay keeps `ingestion` as the first Airflow task, followed by DataGuard,
M2 matching plus its post-match metrics, an M5 export check at the start of dbt
seed, dbt run/test, and a dashboard refresh marker. FAERS ingestion reads CSVs
sequentially, keeps only needed DEMO columns, and partitions DEMO rows into 32
temporary Parquet buckets before ranking versions. It also processes each
FAERS DRUG, REAC, and OUTC quarter file separately, then combines the compact
Parquet parts. This avoids asking DuckDB to parse all years of a source in one
query. Ingestion uses one DuckDB thread and a 4 GB memory cap; temporary files
go under `data/tmp/duckdb_ingestion` and are removed after a successful run.
Other warehouse tasks keep their 6 GB DuckDB limit. The DAG is manual-trigger
only because processing all raw FAERS files takes time.

## Apply and start

Extract this ZIP into `D:\pharma-data-intelligence-platform` and allow the
files under `ingestion/` and `warehouse/` to replace their existing versions. Start Docker
Desktop using the Linux engine and allocate at least 12 GB of memory to Docker
Desktop so the 4 GB DuckDB limit leaves room for Airflow and the operating
system.

From the repository root in PowerShell:

```powershell
docker compose -f .\warehouse\docker-compose.yml --env-file .\.env config
docker compose -f .\warehouse\docker-compose.yml --env-file .\.env up -d --force-recreate airflow
```

Open Airflow at `http://localhost:18080` (demo account `admin` / the password
you set with `airflow users reset-password`). Enable
`pharma_batch`, then trigger it manually. The run order appears in the Airflow
Grid view. Streamlit is at `http://localhost:8501` and reads the same
`data/warehouse/pharma.duckdb` file as the batch tasks.

## M5 export prerequisite

Airflow runs inside a Linux container. Your local SQL Server currently uses
Windows authentication, which the Linux Airflow image cannot use. Before
triggering the DAG, export the current SQL Server M5 tables from Windows with
the working project virtual environment:

```powershell
$env:DIR_DATA = "$PWD\data"
& .\.venv\Scripts\python.exe .\warehouse\scripts\extract_m5.py
```

The DAG checks that all four resulting files exist under
`data\processed\m5\`: `m5_processed.parquet`, `m5_rejected.parquet`,
`m5_needs_review.parquet`, and `m5_metrics.parquet`. It stops with a clear error
if any are missing; it will not silently substitute empty M5 data. This check
runs inside the `dbt_seed` task so the Airflow graph stays compact.

## Notes

- Airflow starts with the real `ingestion` task, reading `data\raw` and writing
  all 11 outputs to `data\staging`. During ingestion DuckDB uses one thread, a
  4 GB memory cap, and the disk-backed temp folder
  `data\tmp\duckdb_ingestion`; allow free disk space there for FAERS processing.
- DataGuard writes validation artifacts below `data\processed\dataguard`.
- Matching writes its Parquet outputs below `data\processed\matching`.
- dbt writes `data\warehouse\pharma.duckdb`; the task runs seed, models, and
  tests as separate Airflow tasks.
- Airflow builds the DuckDB warehouse and refreshes the Streamlit marker. The
  separate SQL Server `dwh` copy is not automatically rewritten by this DAG.
  Use the existing `warehouse\scripts\load_dwh_sqlserver.py --load` from
  Windows after a successful DAG run if the SQL Server copy needs refreshing.
- If Docker ports 8080 or 8501 are already occupied, change the left-hand port
  in the Compose file before starting.
