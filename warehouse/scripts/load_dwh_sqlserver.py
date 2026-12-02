"""Copy final dbt warehouse tables from DuckDB into SQL Server schema `dwh`.

The load is chunked and uses shadow tables (`_load_*`). Each target table is
replaced only after its complete copy succeeds. Existing dbo M5 tables are not
modified. Run from the repository root after a successful dbt build.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb


IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")
SCHEMA = "dwh"
INCLUDED_PREFIXES = ("dim_", "fact_", "mart_")
INCLUDED_TABLES = {"int_m5_events"}


class LoadError(RuntimeError):
    """A readable failure without exposing the SQL Server connection string."""


def find_connection_string() -> str:
    """Load the SQL Server connection string using the M6 extractor's .env search."""
    scripts_dir = Path(__file__).resolve().parent
    sys.path.insert(0, str(scripts_dir))
    try:
        from extract_m5 import find_connection_string as find_m5_connection

        value = find_m5_connection(None)
    except Exception as exc:  # noqa: BLE001
        raise LoadError(f"Could not read SQLSERVER_CONNECTION_STRING: {exc}") from None
    if not value:
        raise LoadError("SQLSERVER_CONNECTION_STRING is missing from the environment and .env files.")
    return value


def qident(name: str) -> str:
    if not IDENTIFIER.fullmatch(name):
        raise LoadError(f"Unsafe SQL identifier: {name}")
    return f"[{name}]"


def duck_ident(name: str) -> str:
    if not IDENTIFIER.fullmatch(name):
        raise LoadError(f"Unsafe DuckDB identifier: {name}")
    return f'"{name}"'


def sql_type(duck_type: str) -> str:
    kind = duck_type.upper().strip()
    if kind in {"BOOLEAN", "BOOL"}:
        return "BIT"
    if kind in {"TINYINT", "UTINYINT"}:
        return "SMALLINT"
    if kind in {"SMALLINT", "INTEGER", "INT"}:
        return "INT"
    if kind in {"BIGINT", "UBIGINT"}:
        return "BIGINT"
    if kind in {"HUGEINT", "UHUGEINT"}:
        return "DECIMAL(38, 0)"
    if kind in {"FLOAT", "REAL"}:
        return "REAL"
    if kind in {"DOUBLE"}:
        return "FLOAT(53)"
    if kind.startswith("DECIMAL(") or kind.startswith("NUMERIC("):
        return kind
    if kind == "DATE":
        return "DATE"
    if "TIMESTAMP WITH TIME ZONE" in kind:
        return "DATETIMEOFFSET(7)"
    if kind.startswith("TIMESTAMP"):
        return "DATETIME2(7)"
    if kind.startswith("TIME"):
        return "TIME(7)"
    if kind in {"BLOB", "BYTEA", "VARBINARY"}:
        return "VARBINARY(MAX)"
    if kind in {"UUID"}:
        return "UNIQUEIDENTIFIER"
    # Model tables contain scalar text/JSON, not nested arrays or structs.
    if kind in {"VARCHAR", "STRING", "JSON"} or kind.startswith(("VARCHAR(", "CHAR(", "ENUM(")):
        return "NVARCHAR(MAX)"
    raise LoadError(f"Unsupported DuckDB type for SQL Server: {duck_type}")


def normalize_value(value: Any, duck_type: str) -> Any:
    if value is None:
        return None
    kind = duck_type.upper()
    if "TIMESTAMP WITH TIME ZONE" in kind and isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    if kind == "UUID":
        return str(value)
    if isinstance(value, Decimal):
        return value
    if hasattr(value, "item"):
        return value.item()
    return value


def source_tables(con: duckdb.DuckDBPyConnection) -> list[str]:
    rows = con.execute(
        """select table_name from information_schema.tables
           where table_schema = 'main' and table_type = 'BASE TABLE'
           order by table_name"""
    ).fetchall()
    names = [row[0] for row in rows]
    selected = [
        name for name in names
        if name.startswith(INCLUDED_PREFIXES) or name in INCLUDED_TABLES
    ]
    if not selected:
        raise LoadError("No dim_*, fact_*, mart_* or int_m5_events tables found in the DuckDB warehouse.")
    return selected


def describe_table(con: duckdb.DuckDBPyConnection, table: str) -> list[tuple[str, str]]:
    rows = con.execute(f"describe select * from main.{duck_ident(table)}").fetchall()
    return [(row[0], row[1]) for row in rows]


def sqlserver_info(connection_string: str):
    try:
        import pyodbc
    except ImportError as exc:
        raise LoadError("pyodbc is missing. Install warehouse requirements in the project .venv.") from exc
    try:
        connection = pyodbc.connect(connection_string, timeout=20)
        cursor = connection.cursor()
        cursor.execute("SELECT CAST(SERVERPROPERTY('Edition') AS nvarchar(128)), DB_NAME()")
        edition, database = cursor.fetchone()
        return connection, str(edition), str(database)
    except Exception as exc:  # noqa: BLE001
        raise LoadError(f"Could not connect to SQL Server: {str(exc).splitlines()[0]}") from None


def create_schema(cursor) -> None:
    cursor.execute(
        "IF SCHEMA_ID(N'dwh') IS NULL EXEC(N'CREATE SCHEMA [dwh] AUTHORIZATION [dbo]')"
    )


def create_table(cursor, table: str, columns: list[tuple[str, str]], target_name: str) -> None:
    col_sql = ", ".join(f"{qident(name)} {sql_type(kind)} NULL" for name, kind in columns)
    cursor.execute(
        f"CREATE TABLE [dwh].{qident(target_name)} ({col_sql})"
    )


def copy_table(source: duckdb.DuckDBPyConnection, target, table: str, batch_size: int) -> int:
    if not IDENTIFIER.fullmatch(table):
        raise LoadError(f"Unsafe source table name: {table}")
    columns = describe_table(source, table)
    if not columns:
        raise LoadError(f"Table has no columns: {table}")
    final_name = table
    stage_name = f"_load_{table}"
    select_columns = ", ".join(duck_ident(name) for name, _ in columns)
    placeholders = ", ".join("?" for _ in columns)
    insert_columns = ", ".join(qident(name) for name, _ in columns)
    insert_sql = f"INSERT INTO [dwh].{qident(stage_name)} ({insert_columns}) VALUES ({placeholders})"

    cursor = target.cursor()
    cursor.execute(f"DROP TABLE IF EXISTS [dwh].{qident(stage_name)}")
    create_table(cursor, table, columns, stage_name)
    target.commit()

    result = source.execute(f"select {select_columns} from main.{duck_ident(table)}")
    total = 0
    cursor.fast_executemany = True
    while True:
        rows = result.fetchmany(batch_size)
        if not rows:
            break
        cleaned = [
            tuple(normalize_value(value, columns[index][1]) for index, value in enumerate(row))
            for row in rows
        ]
        try:
            cursor.executemany(insert_sql, cleaned)
            target.commit()
        except Exception as exc:  # noqa: BLE001
            target.rollback()
            raise LoadError(
                f"Insert failed for {table} after {total:,} rows: {str(exc).splitlines()[0]}"
            ) from None
        total += len(rows)
        if total % 1_000_000 < batch_size:
            print(f"  {table}: {total:,} rows copied")

    cursor.fast_executemany = False
    cursor.execute(f"SELECT COUNT_BIG(*) FROM [dwh].{qident(stage_name)}")
    loaded = int(cursor.fetchone()[0])
    if loaded != total:
        raise LoadError(f"Row count mismatch for {table}: copied {total:,}, SQL Server has {loaded:,}.")

    # Swap only after the full shadow table has loaded and passed its row-count check.
    cursor.execute("BEGIN TRANSACTION")
    cursor.execute(f"DROP TABLE IF EXISTS [dwh].{qident(final_name)}")
    cursor.execute(f"EXEC sp_rename N'dwh.{stage_name}', N'{final_name}'")
    target.commit()
    return loaded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", help="default: DIR_DATA or ./data")
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--check", action="store_true", help="inspect source tables and SQL Server, without writing")
    parser.add_argument("--load", action="store_true", help="copy final dimensions, facts and marts into SQL Server schema dwh")
    args = parser.parse_args(argv)
    if args.check == args.load:
        parser.error("Choose exactly one mode: --check or --load")
    if args.batch_size < 1 or args.batch_size > 20000:
        parser.error("--batch-size must be between 1 and 20000")

    data_dir = Path(args.data_dir or os.environ.get("DIR_DATA", "data")).resolve()
    db_path = data_dir / "warehouse" / "pharma.duckdb"
    if not db_path.is_file():
        raise SystemExit(f"DuckDB warehouse not found: {db_path}. Build the dbt warehouse first.")

    connection_string = find_connection_string()
    source = duckdb.connect(str(db_path), read_only=True)
    target = None
    try:
        tables = source_tables(source)
        target, edition, database = sqlserver_info(connection_string)
        if database.lower() != "pharma_project":
            raise LoadError(
                f"Connection points to database '{database}', expected 'pharma_project'. No tables were loaded."
            )

        print(f"DuckDB source: {db_path} ({db_path.stat().st_size / (1024 ** 3):.2f} GiB)")
        print(f"SQL Server target: {database} ({edition})")
        print(f"Tables selected: {len(tables)} in schema [{SCHEMA}]")
        print("Existing dbo M5 tables are outside this load and will remain unchanged.")
        if "express" in edition.lower():
            print("WARNING: SQL Server Express may impose database-size limits; check available database storage before loading.")
        if args.check:
            for table in tables:
                print(f"  {table}: {len(describe_table(source, table))} columns")
            print("Preflight completed; no SQL Server tables were changed.")
            return 0

        cursor = target.cursor()
        create_schema(cursor)
        target.commit()
        total_rows = 0
        for position, table in enumerate(tables, start=1):
            print(f"[{position}/{len(tables)}] Loading {table}...")
            count = copy_table(source, target, table, args.batch_size)
            total_rows += count
            print(f"  Complete: {table} ({count:,} rows)")
        print(f"Load complete: {len(tables)} tables, {total_rows:,} rows in [{SCHEMA}].")
        print("Open warehouse/sqlserver/analytics_queries.sql in SSMS to query the loaded warehouse.")
        return 0
    except LoadError as exc:
        print(f"SQL Server warehouse load failed: {exc}", file=sys.stderr)
        return 1
    finally:
        source.close()
        if target is not None:
            target.close()


if __name__ == "__main__":
    raise SystemExit(main())
