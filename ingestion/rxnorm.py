"""RxNorm RRF ingestion into the three contract-shaped staging tables."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa

from ingestion.utils import (
    connect_duckdb,
    export_duckdb_query_to_parquet,
    get_logger,
    profile_parquet,
    write_reject_report,
)

logger = get_logger("ingestion.rxnorm")


def _rrf_columns(count: int) -> str:
    """Return explicit DuckDB column names for an RxNorm RRF file.

    DuckDB zero-pads inferred names when an RRF file has ten or more columns
    (for example, ``column00`` instead of ``column0``). Explicit names keep
    the SQL below stable across DuckDB versions.
    """
    columns = ", ".join(f"'column{index}': 'VARCHAR'" for index in range(count))
    return "{" + columns + "}"


CONCEPT_SCHEMA = pa.schema(
    [
        pa.field("RXCUI", pa.string(), nullable=False),
        pa.field("SAB", pa.string(), nullable=False),
        pa.field("TTY", pa.string(), nullable=False),
        pa.field("STR", pa.string(), nullable=False),
        pa.field("SUPPRESS", pa.string(), nullable=True),
    ]
)
NDC_SCHEMA = pa.schema(
    [
        pa.field("RXCUI", pa.string(), nullable=False),
        pa.field("ATN", pa.string(), nullable=False),
        pa.field("SAB", pa.string(), nullable=False),
        pa.field("ATV", pa.string(), nullable=False),
    ]
)
RELATION_SCHEMA = pa.schema(
    [
        pa.field("RXCUI1", pa.string(), nullable=False),
        pa.field("REL", pa.string(), nullable=True),
        pa.field("RXCUI2", pa.string(), nullable=False),
        pa.field("RELA", pa.string(), nullable=True),
        pa.field("SAB", pa.string(), nullable=True),
    ]
)


def _find(raw_dir: Path, name: str) -> Path:
    matches = sorted(raw_dir.rglob(name))
    if not matches:
        raise FileNotFoundError(f"{name} not found under {raw_dir}")
    return matches[0]


def process_rxnorm(raw_dir: Path, staging_dir: Path) -> list[Path]:
    conso = _find(raw_dir, "RXNCONSO.RRF").as_posix().replace("'", "''")
    sat = _find(raw_dir, "RXNSAT.RRF").as_posix().replace("'", "''")
    rel = _find(raw_dir, "RXNREL.RRF").as_posix().replace("'", "''")
    con = connect_duckdb(staging_dir)
    outputs = []
    conso_columns = _rrf_columns(19)
    sat_columns = _rrf_columns(13)
    rel_columns = _rrf_columns(16)

    sources = (
        (
            conso,
            "rxnorm_concept",
            "column0, column14",
            "column0 IS NULL OR TRIM(column0) = '' OR column14 IS NULL OR TRIM(column14) = ''",
            conso_columns,
        ),
        (
            sat,
            "rxnorm_ndc",
            "column0, column10",
            "column0 IS NULL OR TRIM(column0) = '' OR column10 IS NULL OR TRIM(column10) = ''",
            sat_columns,
        ),
        (
            rel,
            "rxnorm_relation",
            "column0, column4",
            "column0 IS NULL OR TRIM(column0) = '' OR column4 IS NULL OR TRIM(column4) = ''",
            rel_columns,
        ),
    )
    for path, source, columns, invalid, read_columns in sources:
        if source == "rxnorm_relation":
            reason = """CASE
                WHEN NULLIF(TRIM(column1), '') IS NOT NULL
                 AND NULLIF(TRIM(column5), '') IS NOT NULL
                 AND UPPER(TRIM(column2)) = 'AUI'
                 AND UPPER(TRIM(column6)) = 'AUI'
                    THEN 'excluded: AUI relation is outside the RXCUI relation contract'
                ELSE 'missing RXCUI1 or RXCUI2'
            END"""
        else:
            reason = "'missing required RxNorm identifier or value'"
        reject_sql = f"""
            SELECT filename AS source_file,
                   ordinality AS source_row,
                   {columns}, {reason} AS reason
            FROM read_csv('{path}', delim='|', header=false, all_varchar=true,
                          columns={read_columns},
                          filename=true) WITH ORDINALITY
            WHERE {invalid}
        """
        write_reject_report(con, reject_sql, source, staging_dir)

    conso_sql = f"""
        SELECT TRIM(column0) AS RXCUI, TRIM(column11) AS SAB,
               TRIM(column12) AS TTY, TRIM(column14) AS STR,
               NULLIF(TRIM(column16), '') AS SUPPRESS
        FROM read_csv('{conso}', delim='|', header=false, all_varchar=true,
                      columns={conso_columns})
        WHERE TRIM(column0) <> '' AND TRIM(column11) = 'RXNORM'
          AND TRIM(column1) = 'ENG' AND TRIM(column14) <> ''
    """
    out = export_duckdb_query_to_parquet(
        con, conso_sql, CONCEPT_SCHEMA, "stg_rxnorm_concept", staging_dir
    )
    concept_count = con.execute(
        f"""
        SELECT COUNT(*) FROM read_csv(
            '{conso}', delim='|', header=false, all_varchar=true,
            columns={conso_columns}
        )
        """
    ).fetchone()[0]
    profile_parquet(out, "rxnorm_concept", concept_count)
    outputs.append(out)

    ndc_sql = f"""
        SELECT TRIM(column0) AS RXCUI, TRIM(column8) AS ATN,
               TRIM(column9) AS SAB, TRIM(column10) AS ATV
        FROM read_csv('{sat}', delim='|', header=false, all_varchar=true,
                      columns={sat_columns})
        WHERE TRIM(column8) = 'NDC' AND TRIM(column0) <> ''
          AND TRIM(column10) <> ''
    """
    out = export_duckdb_query_to_parquet(con, ndc_sql, NDC_SCHEMA, "stg_rxnorm_ndc", staging_dir)
    ndc_count = con.execute(
        f"""
        SELECT COUNT(*) FROM read_csv(
            '{sat}', delim='|', header=false, all_varchar=true,
            columns={sat_columns}
        )
        """
    ).fetchone()[0]
    profile_parquet(out, "rxnorm_ndc", ndc_count)
    outputs.append(out)

    rel_sql = f"""
        SELECT TRIM(column0) AS RXCUI1, NULLIF(TRIM(column3), '') AS REL,
               TRIM(column4) AS RXCUI2, NULLIF(TRIM(column7), '') AS RELA,
               NULLIF(TRIM(column10), '') AS SAB
        FROM read_csv('{rel}', delim='|', header=false, all_varchar=true,
                      columns={rel_columns})
        WHERE TRIM(column0) <> '' AND TRIM(column4) <> ''
    """
    out = export_duckdb_query_to_parquet(
        con, rel_sql, RELATION_SCHEMA, "stg_rxnorm_relation", staging_dir
    )
    relation_count = con.execute(
        f"""
        SELECT COUNT(*) FROM read_csv(
            '{rel}', delim='|', header=false, all_varchar=true,
            columns={rel_columns}
        )
        """
    ).fetchone()[0]
    profile_parquet(out, "rxnorm_relation", relation_count)
    outputs.append(out)
    return outputs
