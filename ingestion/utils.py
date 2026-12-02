from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common.settings import layer_dir as get_layer_dir


def connect_duckdb(staging_dir: Path) -> duckdb.DuckDBPyConnection:
    """Open a disk-spilling DuckDB connection with conservative resources.

    FAERS raw files are large. Limiting DuckDB's worker threads prevents each
    CSV reader from allocating many parser buffers inside Docker. Operations
    that exceed the memory budget can spill below the data directory.
    """
    threads = int(os.environ.get("DUCKDB_THREADS", "1"))
    if threads < 1:
        raise ValueError("DUCKDB_THREADS must be at least 1")

    memory_limit = os.environ.get("DUCKDB_MEMORY_LIMIT", "2GB").strip()
    if not re.fullmatch(r"\d+(?:\.\d+)?\s*(?:B|KB|MB|GB|TB)", memory_limit, re.IGNORECASE):
        raise ValueError("DUCKDB_MEMORY_LIMIT must look like 2GB or 1500MB")

    default_temp = staging_dir.parent / "tmp" / "duckdb_ingestion"
    temp_dir = Path(os.environ.get("DUCKDB_TEMP_DIRECTORY", str(default_temp)))
    temp_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(":memory:")
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    safe_temp_dir = str(temp_dir).replace("'", "''")
    con.execute(f"SET temp_directory = '{safe_temp_dir}'")
    con.execute("SET preserve_insertion_order = false")
    return con


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


def layer_dir(layer: str) -> Path:
    return get_layer_dir(layer)


def export_duckdb_query_to_parquet(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    schema: pa.Schema,
    table_name: str,
    staging_dir: Path,
) -> Path:
    staging_dir.mkdir(parents=True, exist_ok=True)
    out_path = staging_dir / f"{table_name}.parquet"
    target = out_path.as_posix().replace("'", "''")
    con.execute(f"COPY ({sql}) TO '{target}' (FORMAT PARQUET, COMPRESSION SNAPPY)")

    actual = pq.read_schema(out_path)
    if actual.names != schema.names:
        raise ValueError(
            f"{table_name} columns do not match its contract: "
            f"expected {schema.names}, got {actual.names}"
        )
    wrong_types = {
        field.name: (str(actual.field(field.name).type), str(field.type))
        for field in schema
        if actual.field(field.name).type != field.type
    }
    if wrong_types:
        raise ValueError(f"{table_name} types do not match its contract: {wrong_types}")

    required = [field.name for field in schema if not field.nullable]
    if required:
        missing_check = " OR ".join(f'"{name}" IS NULL' for name in required)
        null_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{target}') WHERE {missing_check}"
        ).fetchone()[0]
        if null_count:
            raise ValueError(f"{table_name} has {null_count} rows with missing required values")
    return out_path


def profile_parquet(parquet_path: Path, source: str, raw_count: int) -> dict:
    meta = pq.read_metadata(parquet_path)
    staged_count = meta.num_rows
    schema = pq.read_schema(parquet_path)
    null_counts = {field.name: 0 for field in schema}
    has_null_statistics = True
    date_bounds: dict[str, list[object]] = {
        field.name: [] for field in schema if pa.types.is_date(field.type)
    }
    for row_group in range(meta.num_row_groups):
        for column, field in enumerate(schema):
            statistics = meta.row_group(row_group).column(column).statistics
            if statistics is None or statistics.null_count is None:
                has_null_statistics = False
                continue
            null_counts[field.name] += statistics.null_count
            if (
                field.name in date_bounds
                and statistics.min is not None
                and statistics.max is not None
            ):
                date_bounds[field.name].extend([statistics.min, statistics.max])
    date_ranges = {
        name: {"min": str(min(values)), "max": str(max(values))}
        for name, values in date_bounds.items()
        if values
    }
    report = {
        "source": source,
        "file": parquet_path.name,
        "raw_rows": raw_count,
        "staged_rows": staged_count,
        "dropped_rows": max(0, raw_count - staged_count),
        "columns": meta.num_columns,
        "schema": {field.name: str(field.type) for field in schema},
        "null_counts": null_counts if has_null_statistics else None,
        "date_ranges": date_ranges,
    }
    profile_path = parquet_path.with_suffix(".profile.json")
    profile_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def write_reject_report(
    con: duckdb.DuckDBPyConnection,
    query: str,
    source: str,
    staging_dir: Path,
) -> Path:
    """Save rejected input rows with their source file and row number."""
    reject_dir = staging_dir / "rejected"
    reject_dir.mkdir(parents=True, exist_ok=True)
    reject_path = (reject_dir / f"{source}_rejected.csv").as_posix().replace("'", "''")
    con.execute(f"COPY ({query}) TO '{reject_path}' (HEADER, DELIMITER ',', QUOTE '\"')")
    return Path(reject_path.replace("''", "'"))


STAGING_AUDIT_KEYS: dict[str, tuple[str, ...] | None] = {
    "stg_faers_demo": ("caseid",),
    "stg_faers_drug": ("primaryid", "drug_seq"),
    "stg_faers_reac": ("primaryid", "pt"),
    "stg_faers_outc": ("primaryid", "outc_cod"),
    "stg_rxnorm_concept": None,
    "stg_rxnorm_ndc": None,
    "stg_rxnorm_relation": None,
    "stg_ndc_product": ("productndc",),
    "stg_ndc_package": ("ndcpackagecode",),
    "stg_nadac": ("ndc", "effective_date"),
    "stg_eg_product": None,
}


def audit_staging(staging_dir: Path) -> list[dict[str, object]]:
    """Print exact grain and profile-count checks on completed staging files."""
    con = connect_duckdb(staging_dir)
    results: list[dict[str, object]] = []
    for table, configured_keys in STAGING_AUDIT_KEYS.items():
        parquet_path = staging_dir / f"{table}.parquet"
        if not parquet_path.is_file():
            raise FileNotFoundError(f"Staging file not found: {parquet_path}")

        schema = pq.read_schema(parquet_path)
        columns = configured_keys or tuple(schema.names)
        missing = sorted(set(columns) - set(schema.names))
        if missing:
            raise ValueError(f"{table} is missing audit columns: {missing}")
        struct_fields = ", ".join(f'k{index} := "{name}"' for index, name in enumerate(columns))
        null_predicate = (
            " OR ".join(f'"{name}" IS NULL' for name in columns) if configured_keys else "FALSE"
        )
        safe_path = parquet_path.as_posix().replace("'", "''")
        row_count, distinct_keys, null_key_rows = con.execute(
            f"""
            SELECT COUNT(*),
                   COUNT(DISTINCT struct_pack({struct_fields})),
                   COUNT(*) FILTER (WHERE {null_predicate})
            FROM read_parquet('{safe_path}')
            """
        ).fetchone()

        profile_path = parquet_path.with_suffix(".profile.json")
        if not profile_path.is_file():
            raise FileNotFoundError(f"Staging profile not found: {profile_path}")
        profile = json.loads(profile_path.read_text(encoding="utf-8"))
        if profile.get("staged_rows") != row_count:
            raise ValueError(f"{table}: profile row count does not match Parquet metadata")

        result = {
            "table": table,
            "key_kind": "declared_grain" if configured_keys else "full_row",
            "key_columns": list(columns),
            "raw_rows": profile.get("raw_rows"),
            "staged_rows": row_count,
            "dropped_rows": profile.get("dropped_rows"),
            "distinct_keys": distinct_keys,
            "duplicate_rows": row_count - distinct_keys,
            "null_key_rows": null_key_rows,
        }
        results.append(result)
        logging.getLogger(__name__).info(
            "%s: raw=%s staged=%d dropped=%s duplicate_rows=%d null_key_rows=%d",
            table,
            result["raw_rows"],
            row_count,
            result["dropped_rows"],
            result["duplicate_rows"],
            null_key_rows,
        )
    return results
