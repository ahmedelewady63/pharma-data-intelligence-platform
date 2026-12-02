"""Manual, real-data batch DAG for the Pharma Data Intelligence Platform.

The DAG runs from the mounted repository root. Set DIR_DATA to the repository's
data folder in docker-compose.yml; all tasks use the project's actual CLIs.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

REPO_ROOT = os.environ.get("PHARMA_REPO_ROOT", "/opt/pharma")
WAREHOUSE = f"{REPO_ROOT}/warehouse"
DATA_DIR = os.environ.get("DIR_DATA", f"{REPO_ROOT}/data")
PY = os.environ.get("PHARMA_PYTHON", "python")
DBT = os.environ.get("PHARMA_DBT", "dbt")
DBT_PROJECT = f"{WAREHOUSE}/dbt/pharma_dwh"
DBT_ARGS = (
    f"--project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT} "
    "--vars 'staging_subdir: staging'"
)

TASK_ENV = {
    "DIR_DATA": DATA_DIR,
    "PYTHONPATH": REPO_ROOT,
    "DUCKDB_THREADS": os.environ.get("DUCKDB_THREADS", "1"),
    "DUCKDB_MEMORY_LIMIT": os.environ.get("DUCKDB_MEMORY_LIMIT", "4GB"),
    # Optional because full column profiles scan every value in multi-million-row tables.
    "DATAGUARD_PROFILE": os.environ.get("DATAGUARD_PROFILE", "0"),
}
INGESTION_ENV = {
    **TASK_ENV,
    "DUCKDB_THREADS": "1",
    "DUCKDB_MEMORY_LIMIT": os.environ.get("INGESTION_DUCKDB_MEMORY_LIMIT", "4GB"),
    "DUCKDB_TEMP_DIRECTORY": f"{DATA_DIR}/tmp/duckdb_ingestion",
}

default_args = {
    "owner": "pharma-integration",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="pharma_batch",
    description="Raw ingestion > DataGuard > matching > M5 export > dbt warehouse",
    start_date=datetime(2026, 11, 1),
    schedule=None,  # Full FAERS ingestion is large; run manually when intended.
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["pharma", "batch", "integration"],
) as dag:
    ingestion = BashOperator(
        task_id="ingestion",
        bash_command=(
            f"set -euo pipefail; cd {REPO_ROOT}; "
            f"{PY} -m ingestion.run --source all "
            f"--raw-dir '{DATA_DIR}/raw' --staging-dir '{DATA_DIR}/staging'"
        ),
        retries=0,
        env=INGESTION_ENV,
        append_env=True,
    )

    dataguard = BashOperator(
        task_id="dataguard",
        bash_command=(
            f"set -euo pipefail; cd {REPO_ROOT}; "
            'run_id="${AIRFLOW_CTX_DAG_RUN_ID:?Airflow run id is missing}"; '
            'safe_run_id=$(printf "%s" "$run_id" | sed -E "s/[^A-Za-z0-9_.-]+/_/g"); '
            f"out_dir='{DATA_DIR}/processed/dataguard'; "
            'for table in rejected_records needs_review_records incident_log quality_metrics '
            'quality_summary profiling_reports; do '
            'rm -f "$out_dir/$table/${safe_run_id}__"*.parquet; done; '
            f"for file in '{DATA_DIR}'/staging/stg_*.parquet; do "
            "[ -f \"$file\" ] || { echo 'No staging Parquet files found'; exit 1; }; "
            "source_name=$(basename \"$file\" .parquet); "
            f"if [ \"${{DATAGUARD_PROFILE:-0}}\" = 1 ]; then "
            f"{PY} -m dataguard.cli profile \"$file\" "
            f"--source \"$source_name\" --run-id \"$run_id\" "
            f"--out '{DATA_DIR}/processed/dataguard'; fi; "
            'reference_args=(); case "$source_name" in '
            'stg_faers_drug|stg_faers_reac|stg_faers_outc) '
            f'reference_args=(--reference '
            f'"stg_faers_demo.primaryid={DATA_DIR}/staging/stg_faers_demo.parquet" '
            f'--reference-excluded '
            f'"stg_faers_demo.primaryid={DATA_DIR}/processed/dataguard/rejected_records/'
            f'${{safe_run_id}}__stg_faers_demo.parquet");; '
            'esac; '
            f"{PY} -m dataguard.cli validate \"$file\" --source \"$source_name\" "
            f"--engine duckdb --run-id \"$run_id\" \"${{reference_args[@]}}\" "
            f"--out '{DATA_DIR}/processed/dataguard'; done"
        ),
        env=TASK_ENV,
        append_env=True,
        retries=0,
    )

    matching = BashOperator(
        task_id="matching",
        bash_command=(
            "set -euo pipefail; "
            'run_id="${AIRFLOW_CTX_DAG_RUN_ID:?Airflow run id is missing}"; '
            'safe_run_id=$(printf "%s" "$run_id" | sed -E "s/[^A-Za-z0-9_.-]+/_/g"); '
            f"out_dir='{DATA_DIR}/processed/dataguard'; "
            'for source_name in match_drug match_product_us match_product_eg; do '
            'for table in rejected_records needs_review_records incident_log quality_metrics '
            'quality_summary; do '
            'rm -f "$out_dir/$table/${safe_run_id}__${source_name}.parquet"; done; done; '
            'rm -f "$out_dir/quality_observations/${safe_run_id}__post_match.parquet"; '
            'rm -f "$out_dir/reports/quality_${safe_run_id}.md"; '
            f"cd {REPO_ROOT}; {PY} -m matching.run "
            f"--staging-dir '{DATA_DIR}/staging' "
            f"--output-dir '{DATA_DIR}/processed/matching' --fuzzy-egypt "
            f"--dataguard-dir '{DATA_DIR}/processed/dataguard' --dataguard-run-id \"$run_id\"; "
            f"for file in '{DATA_DIR}'/processed/matching/match_*.parquet; do "
            "[ -f \"$file\" ] || { echo 'No matching Parquet outputs found'; exit 1; }; "
            "source_name=$(basename \"$file\" .parquet); "
            f"{PY} -m dataguard.cli validate \"$file\" --source \"$source_name\" "
            f"--engine duckdb --run-id \"$run_id\" --out '{DATA_DIR}/processed/dataguard'; done; "
            f"{PY} -m dataguard.cli post-match "
            f"--match-drug '{DATA_DIR}/processed/matching/match_drug.parquet' "
            f"--run-id \"$run_id\" --out '{DATA_DIR}/processed/dataguard'; "
            f"{PY} -m dataguard.cli report --run-id \"$run_id\" --name \"quality_$run_id\" "
            f"--out '{DATA_DIR}/processed/dataguard'"
        ),
        env=TASK_ENV,
        append_env=True,
        retries=0,
    )

    # SQL Server Windows authentication is not available inside the Linux
    # Airflow container. The supported path is to export M5 Parquet on Windows
    # before triggering the DAG. This task fails clearly if those files are absent.
    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=(
            "set -euo pipefail; "
            f"for table in processed rejected needs_review metrics; do "
            f"file='{DATA_DIR}/processed/m5/m5_'\"$table\"'.parquet'; "
            "[ -s \"$file\" ] || { echo \"Missing M5 export: $file. "
            "Run warehouse/scripts/extract_m5.py from Windows first.\"; exit 1; }; "
            "done; echo 'All four M5 Parquet exports are present.'; "
            f"mkdir -p '{DATA_DIR}/warehouse'; "
            f"cd {WAREHOUSE}; {DBT} seed {DBT_ARGS}"
        ),
        env=TASK_ENV,
        append_env=True,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"set -euo pipefail; cd {WAREHOUSE}; {DBT} run {DBT_ARGS}",
        env=TASK_ENV,
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"set -euo pipefail; cd {WAREHOUSE}; {DBT} test {DBT_ARGS}",
        env=TASK_ENV,
        append_env=True,
    )

    dashboard_refresh = BashOperator(
        task_id="dashboard_refresh",
        bash_command=(
            "set -euo pipefail; "
            f"{PY} {WAREHOUSE}/scripts/check_dashboard_ready.py; "
            f"touch '{DATA_DIR}/warehouse/.last_refresh'; echo 'Warehouse refreshed.'"
        ),
        env=TASK_ENV,
        append_env=True,
    )

    (
        ingestion
        >> dataguard
        >> matching
        >> dbt_seed
        >> dbt_run
        >> dbt_test
        >> dashboard_refresh
    )
