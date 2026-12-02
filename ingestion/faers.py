"""FAERS staging with latest-case filtering and contract-shaped outputs."""

from __future__ import annotations

import csv
import os
import shutil
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.utils import (
    connect_duckdb,
    export_duckdb_query_to_parquet,
    get_logger,
    profile_parquet,
    write_reject_report,
)

logger = get_logger("ingestion.faers")

EVENT_DATE_SQL = """CASE
    WHEN regexp_full_match(TRIM(event_dt), '[0-9]{8}')
        THEN TRY_STRPTIME(TRIM(event_dt), '%Y%m%d')::DATE
    WHEN regexp_full_match(TRIM(event_dt), '[0-9]{4}-[0-9]{2}-[0-9]{2}')
        THEN TRY_CAST(TRIM(event_dt) AS DATE)
    WHEN regexp_full_match(TRIM(event_dt), '[0-9]{4}-[0-9]{2}')
        THEN TRY_CAST(TRIM(event_dt) || '-01' AS DATE)
    WHEN regexp_full_match(TRIM(event_dt), '[0-9]{4}')
        THEN TRY_CAST(TRIM(event_dt) || '-01-01' AS DATE)
    ELSE NULL END"""
EVENT_DATE_MIN = "DATE '1900-01-01'"

DEMO_SCHEMA = pa.schema(
    [
        pa.field("primaryid", pa.string(), nullable=False),
        pa.field("caseid", pa.string(), nullable=False),
        pa.field("caseversion", pa.int32(), nullable=False),
        pa.field("event_dt", pa.date32(), nullable=True),
        pa.field("fda_dt", pa.date32(), nullable=False),
        pa.field("age", pa.float64(), nullable=True),
        pa.field("age_cod", pa.string(), nullable=True),
        pa.field("sex", pa.string(), nullable=True),
        pa.field("occp_cod", pa.string(), nullable=True),
        pa.field("reporter_country", pa.string(), nullable=True),
        pa.field("occr_country", pa.string(), nullable=True),
    ]
)
DRUG_SCHEMA = pa.schema(
    [
        pa.field("primaryid", pa.string(), nullable=False),
        pa.field("drug_seq", pa.int32(), nullable=False),
        pa.field("role_cod", pa.string(), nullable=True),
        pa.field("drugname", pa.string(), nullable=True),
        pa.field("prod_ai", pa.string(), nullable=True),
        pa.field("route", pa.string(), nullable=True),
        pa.field("nda_num", pa.string(), nullable=True),
        pa.field("dose_amt", pa.float64(), nullable=True),
        pa.field("dose_unit", pa.string(), nullable=True),
        pa.field("dose_form", pa.string(), nullable=True),
        pa.field("dose_freq", pa.string(), nullable=True),
    ]
)
REAC_SCHEMA = pa.schema(
    [
        pa.field("primaryid", pa.string(), nullable=False),
        pa.field("pt", pa.string(), nullable=False),
    ]
)
OUTC_SCHEMA = pa.schema(
    [
        pa.field("primaryid", pa.string(), nullable=False),
        pa.field("outc_cod", pa.string(), nullable=False),
    ]
)


def _files(raw_dir: Path, prefix: str) -> list[str]:
    files = sorted(
        path.as_posix().replace("'", "''")
        for path in raw_dir.rglob("*.txt")
        if path.name.upper().startswith(prefix)
    )
    if not files:
        raise FileNotFoundError(f"FAERS {prefix}*.txt not found under {raw_dir}")
    return files


def _file_list(paths: list[str]) -> str:
    return "[" + ", ".join(f"'{path}'" for path in paths) + "]"


def _raw_count(con: duckdb.DuckDBPyConnection, files: str) -> int:
    return con.execute(
        f"SELECT COUNT(*) FROM read_csv({files}, delim='$', header=true, "
        "all_varchar=true, union_by_name=true, strict_mode=false, parallel=false)"
    ).fetchone()[0]


def _demo_reject_query(one_file: str) -> str:
    return f"""
        SELECT filename AS source_file, ordinality AS source_row,
               TRIM(primaryid) AS primaryid, TRIM(caseid) AS caseid,
               TRIM(event_dt) AS event_dt,
               CASE
                   WHEN NULLIF(TRIM(primaryid), '') IS NULL THEN 'missing primaryid'
                   WHEN NULLIF(TRIM(caseid), '') IS NULL THEN 'missing caseid'
                   WHEN TRY_CAST(caseversion AS INTEGER) IS NULL THEN 'invalid caseversion'
                   WHEN COALESCE(TRY_STRPTIME(TRIM(fda_dt), '%Y%m%d')::DATE,
                                 TRY_CAST(TRIM(fda_dt) AS DATE)) IS NULL
                       THEN 'invalid fda_dt'
                   WHEN NULLIF(TRIM(event_dt), '') IS NOT NULL
                        AND ({EVENT_DATE_SQL}) IS NULL
                       THEN 'invalid event_dt'
                   WHEN ({EVENT_DATE_SQL}) IS NOT NULL
                        AND (({EVENT_DATE_SQL}) < {EVENT_DATE_MIN}
                             OR ({EVENT_DATE_SQL}) > CURRENT_DATE)
                       THEN 'event_dt outside accepted range'
               END AS reason
        FROM read_csv({one_file}, delim='$', header=true, all_varchar=true,
                      union_by_name=true, filename=true, strict_mode=false,
                      parallel=false) WITH ORDINALITY
        WHERE NULLIF(TRIM(primaryid), '') IS NULL
           OR NULLIF(TRIM(caseid), '') IS NULL
           OR TRY_CAST(caseversion AS INTEGER) IS NULL
           OR COALESCE(TRY_STRPTIME(TRIM(fda_dt), '%Y%m%d')::DATE,
                       TRY_CAST(TRIM(fda_dt) AS DATE)) IS NULL
           OR (NULLIF(TRIM(event_dt), '') IS NOT NULL
               AND (({EVENT_DATE_SQL}) IS NULL
                    OR ({EVENT_DATE_SQL}) < {EVENT_DATE_MIN}
                    OR ({EVENT_DATE_SQL}) > CURRENT_DATE))
    """


def _merge_csv_reports(parts: list[Path], destination: Path) -> None:
    """Merge small per-source reject reports without holding them in memory."""
    if not parts:
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as output:
        writer = None
        for part in parts:
            with part.open("r", encoding="utf-8-sig", newline="") as source:
                reader = csv.reader(source)
                header = next(reader, None)
                if header is None:
                    continue
                if writer is None:
                    writer = csv.writer(output)
                    writer.writerow(header)
                writer.writerows(reader)


def _combine_parquet_parts(
    con: duckdb.DuckDBPyConnection,
    parts: list[Path],
    output: Path,
) -> None:
    """Combine per-quarter outputs with a streaming DuckDB COPY."""
    if not parts:
        raise ValueError(f"No valid FAERS input rows were found for {output.name}")
    part_list = _file_list([p.as_posix().replace("'", "''") for p in parts])
    target = output.as_posix().replace("'", "''")
    con.execute(
        f"COPY (SELECT * FROM read_parquet({part_list})) TO '{target}' "
        "(FORMAT PARQUET, COMPRESSION SNAPPY)"
    )


def process_faers(raw_dir: Path, staging_dir: Path) -> list[Path]:
    """Keep each case's newest version and stage its matching child rows."""
    con = connect_duckdb(staging_dir)
    demo_paths = _files(raw_dir, "DEMO")
    demo_files = _file_list(demo_paths)
    demo_count = _raw_count(con, demo_files)

    demo_rejects = "\nUNION ALL\n".join(
        _demo_reject_query(_file_list([path])) for path in demo_paths
    )
    write_reject_report(con, demo_rejects, "faers_demo", staging_dir)

    # A single ROW_NUMBER over every FAERS DEMO quarter can exceed a laptop's
    # Docker memory. Hash-partition the narrow input to Parquet in one pass,
    # then rank each partition separately. Every version of a caseid hashes to
    # the same partition, so this preserves the global latest-version rule.
    temp_root = Path(
        os.environ.get(
            "DUCKDB_TEMP_DIRECTORY",
            str(staging_dir.parent / "tmp" / "duckdb_ingestion"),
        )
    )
    work_dir = temp_root / "faers_demo_partitions"
    if work_dir.exists():
        shutil.rmtree(work_dir)
    bucketed_dir = work_dir / "bucketed"
    winners_dir = work_dir / "latest"
    work_dir.mkdir(parents=True, exist_ok=True)
    winners_dir.mkdir(parents=True, exist_ok=True)

    bucket_count = 32
    bucket_query = f"""
        SELECT TRIM(primaryid) AS primaryid, TRIM(caseid) AS caseid,
               caseversion, event_dt, fda_dt, age, age_cod, sex, occp_cod,
               reporter_country, occr_country,
               CAST(hash(TRIM(caseid)) % {bucket_count} AS INTEGER) AS case_bucket
        FROM read_csv({demo_files}, delim='$', header=true, all_varchar=true,
                      union_by_name=true, ignore_errors=false, strict_mode=false,
                      parallel=false)
        WHERE NULLIF(TRIM(caseid), '') IS NOT NULL
          AND NULLIF(TRIM(primaryid), '') IS NOT NULL
          AND TRY_CAST(caseversion AS INTEGER) IS NOT NULL
    """
    bucketed_path = bucketed_dir.as_posix().replace("'", "''")
    con.execute(
        f"COPY ({bucket_query}) TO '{bucketed_path}' "
        "(FORMAT PARQUET, PARTITION_BY (case_bucket), COMPRESSION SNAPPY)"
    )

    latest_files: list[Path] = []
    for bucket_dir in sorted(bucketed_dir.glob("case_bucket=*")):
        parquet_parts = sorted(bucket_dir.glob("*.parquet"))
        if not parquet_parts:
            continue
        part_list = _file_list([path.as_posix().replace("'", "''") for path in parquet_parts])
        latest_path = winners_dir / f"latest_{bucket_dir.name.split('=')[-1]}.parquet"
        safe_latest_path = latest_path.as_posix().replace("'", "''")
        con.execute(
            f"""
            COPY (
                SELECT primaryid, caseid, caseversion, event_dt, fda_dt,
                       age, age_cod, sex, occp_cod, reporter_country, occr_country
                FROM read_parquet({part_list})
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY caseid
                    ORDER BY TRY_CAST(caseversion AS INTEGER) DESC, primaryid DESC
                ) = 1
            ) TO '{safe_latest_path}' (FORMAT PARQUET, COMPRESSION SNAPPY)
            """
        )
        latest_files.append(latest_path)

    if not latest_files:
        raise ValueError("FAERS DEMO input contains no valid case rows")
    latest_list = _file_list([path.as_posix().replace("'", "''") for path in latest_files])
    con.execute(f"CREATE TEMP VIEW latest_demo AS SELECT * FROM read_parquet({latest_list})")

    event_date = f"""CASE
        WHEN ({EVENT_DATE_SQL}) BETWEEN {EVENT_DATE_MIN} AND CURRENT_DATE
            THEN ({EVENT_DATE_SQL})
        ELSE NULL END"""
    fda_date = """COALESCE(
        TRY_STRPTIME(TRIM(fda_dt), '%Y%m%d')::DATE,
        TRY_CAST(TRIM(fda_dt) AS DATE)
    )"""
    age_years = """CASE UPPER(TRIM(age_cod))
        WHEN 'YR' THEN TRY_CAST(age AS DOUBLE)
        WHEN 'DEC' THEN TRY_CAST(age AS DOUBLE) * 10
        WHEN 'MON' THEN TRY_CAST(age AS DOUBLE) / 12
        WHEN 'WK' THEN TRY_CAST(age AS DOUBLE) * 7 / 365.25
        WHEN 'DY' THEN TRY_CAST(age AS DOUBLE) / 365.25
        ELSE NULL END"""

    demo_sql = f"""
        SELECT TRIM(primaryid) AS primaryid, TRIM(caseid) AS caseid,
               TRY_CAST(caseversion AS INTEGER) AS caseversion,
               {event_date} AS event_dt, {fda_date} AS fda_dt,
               CASE WHEN ({age_years}) BETWEEN 0 AND 120 THEN ({age_years}) ELSE NULL END AS age,
               NULLIF(TRIM(age_cod), '') AS age_cod,
               CASE
                   WHEN UPPER(TRIM(sex)) IN ('F', 'M', 'UNK', 'NS') THEN UPPER(TRIM(sex))
                   WHEN NULLIF(TRIM(sex), '') IS NULL THEN NULL
                   ELSE 'UNK'
               END AS sex,
               NULLIF(TRIM(occp_cod), '') AS occp_cod,
               NULLIF(TRIM(reporter_country), '') AS reporter_country,
               NULLIF(TRIM(occr_country), '') AS occr_country
        FROM latest_demo
        WHERE {fda_date} IS NOT NULL
          AND (
              NULLIF(TRIM(event_dt), '') IS NULL
              OR ({EVENT_DATE_SQL}) BETWEEN {EVENT_DATE_MIN} AND CURRENT_DATE
          )
    """
    demo_out = export_duckdb_query_to_parquet(
        con, demo_sql, DEMO_SCHEMA, "stg_faers_demo", staging_dir
    )
    profile_parquet(demo_out, "faers_demo", demo_count)
    outputs = [demo_out]

    con.execute(f"CREATE TEMP TABLE stg_demo_ids AS SELECT primaryid FROM ({demo_sql}) AS latest")
    selected_ids = "SELECT primaryid FROM stg_demo_ids"

    drug_paths = [Path(p) for p in _files(raw_dir, "DRUG")]
    drug_count = sum(_raw_count(con, _file_list([p.as_posix()])) for p in drug_paths)
    drug_work = work_dir / "drug_parts"
    drug_work.mkdir(parents=True, exist_ok=True)
    drug_parquet_parts: list[Path] = []
    drug_reject_parts: list[Path] = []
    for index, drug_path in enumerate(drug_paths):
        logger.info(
            "Reading FAERS DRUG file %d/%d: %s",
            index + 1,
            len(drug_paths),
            drug_path.name,
        )
        one_file = _file_list([drug_path.as_posix().replace("'", "''")])
        rejects = f"""
            SELECT filename AS source_file, ordinality AS source_row,
                   TRIM(primaryid) AS primaryid, TRIM(drug_seq) AS drug_seq,
                   CASE
                       WHEN NULLIF(TRIM(primaryid), '') IS NULL THEN 'missing primaryid'
                       WHEN TRY_CAST(drug_seq AS INTEGER) IS NULL THEN 'invalid drug_seq'
                   END AS reason
            FROM read_csv({one_file}, delim='$', header=true, all_varchar=true,
                          filename=true, strict_mode=false, parallel=false)
                 WITH ORDINALITY
            WHERE NULLIF(TRIM(primaryid), '') IS NULL
               OR TRY_CAST(drug_seq AS INTEGER) IS NULL
        """
        reject_part = drug_work / f"drug_reject_{index:03d}.csv"
        reject_path = reject_part.as_posix().replace("'", "''")
        con.execute(f"COPY ({rejects}) TO '{reject_path}' (HEADER, DELIMITER ',', QUOTE '\"')")
        drug_reject_parts.append(reject_part)
        drug_sql = f"""
            SELECT TRIM(d.primaryid) AS primaryid, TRY_CAST(d.drug_seq AS INTEGER) AS drug_seq,
                   NULLIF(TRIM(d.role_cod), '') AS role_cod,
                   NULLIF(
                       regexp_replace(UPPER(TRIM(d.drugname)), '[[:punct:]]+$', ''), ''
                   ) AS drugname,
                   NULLIF(TRIM(d.prod_ai), '') AS prod_ai,
                   NULLIF(TRIM(d.route), '') AS route,
                   NULLIF(TRIM(d.nda_num), '') AS nda_num,
                   TRY_CAST(d.dose_amt AS DOUBLE) AS dose_amt,
                   NULLIF(TRIM(d.dose_unit), '') AS dose_unit,
                   NULLIF(TRIM(d.dose_form), '') AS dose_form,
                   NULLIF(TRIM(d.dose_freq), '') AS dose_freq
            FROM read_csv({one_file}, delim='$', header=true, all_varchar=true,
                          ignore_errors=false, strict_mode=false, parallel=false) d
            WHERE NULLIF(TRIM(d.primaryid), '') IS NOT NULL
              AND TRY_CAST(d.drug_seq AS INTEGER) IS NOT NULL
              AND TRIM(d.primaryid) IN ({selected_ids})
        """
        part = drug_work / f"drug_{index:03d}.parquet"
        safe_part = part.as_posix().replace("'", "''")
        con.execute(f"COPY ({drug_sql}) TO '{safe_part}' (FORMAT PARQUET, COMPRESSION SNAPPY)")
        drug_parquet_parts.append(part)
    _merge_csv_reports(
        drug_reject_parts,
        staging_dir / "rejected" / "faers_drug_rejected.csv",
    )
    drug_out = staging_dir / "stg_faers_drug.parquet"
    _combine_parquet_parts(con, drug_parquet_parts, drug_out)
    actual = pq.read_schema(drug_out)
    if actual.names != DRUG_SCHEMA.names:
        raise ValueError(f"stg_faers_drug columns do not match contract: {actual.names}")
    profile_parquet(drug_out, "faers_drug", drug_count)
    outputs.append(drug_out)

    for prefix, column, schema, table in (
        ("REAC", "pt", REAC_SCHEMA, "stg_faers_reac"),
        ("OUTC", "outc_cod", OUTC_SCHEMA, "stg_faers_outc"),
    ):
        input_paths = [Path(p) for p in _files(raw_dir, prefix)]
        raw_count = 0
        table_work = work_dir / f"{prefix.lower()}_parts"
        table_work.mkdir(parents=True, exist_ok=True)
        parquet_parts: list[Path] = []
        reject_parts: list[Path] = []
        for index, input_path in enumerate(input_paths):
            logger.info(
                "Reading FAERS %s file %d/%d: %s",
                prefix,
                index + 1,
                len(input_paths),
                input_path.name,
            )
            one_file = _file_list([input_path.as_posix().replace("'", "''")])
            raw_count += _raw_count(con, one_file)
            rejects = f"""
                SELECT filename AS source_file, ordinality AS source_row,
                       TRIM(primaryid) AS primaryid, TRIM({column}) AS {column},
                       CASE
                           WHEN NULLIF(TRIM(primaryid), '') IS NULL THEN 'missing primaryid'
                           WHEN NULLIF(TRIM({column}), '') IS NULL THEN 'missing {column}'
                       END AS reason
                FROM read_csv({one_file}, delim='$', header=true, all_varchar=true,
                              filename=true, strict_mode=false, parallel=false)
                     WITH ORDINALITY
                WHERE NULLIF(TRIM(primaryid), '') IS NULL
                   OR NULLIF(TRIM({column}), '') IS NULL
            """
            reject_part = table_work / f"reject_{index:03d}.csv"
            safe_reject = reject_part.as_posix().replace("'", "''")
            con.execute(f"COPY ({rejects}) TO '{safe_reject}' (HEADER, DELIMITER ',', QUOTE '\"')")
            reject_parts.append(reject_part)
            sql = f"""
                SELECT TRIM(src.primaryid) AS primaryid, TRIM(src.{column}) AS {column}
                FROM read_csv({one_file}, delim='$', header=true, all_varchar=true,
                              ignore_errors=false, strict_mode=false, parallel=false) src
                WHERE NULLIF(TRIM(src.primaryid), '') IS NOT NULL
                  AND NULLIF(TRIM(src.{column}), '') IS NOT NULL
                  AND TRIM(src.primaryid) IN ({selected_ids})
            """
            part = table_work / f"part_{index:03d}.parquet"
            safe_part = part.as_posix().replace("'", "''")
            con.execute(f"COPY ({sql}) TO '{safe_part}' (FORMAT PARQUET, COMPRESSION SNAPPY)")
            parquet_parts.append(part)
        _merge_csv_reports(
            reject_parts,
            staging_dir / "rejected" / f"{table.removeprefix('stg_')}_rejected.csv",
        )
        out = staging_dir / f"{table}.parquet"
        _combine_parquet_parts(con, parquet_parts, out)
        actual = pq.read_schema(out)
        if actual.names != schema.names:
            raise ValueError(f"{table} columns do not match contract: {actual.names}")
        profile_parquet(out, table.removeprefix("stg_"), raw_count)
        outputs.append(out)

    logger.info("FAERS staged outputs: %s", [path.name for path in outputs])
    shutil.rmtree(work_dir, ignore_errors=True)
    return outputs
