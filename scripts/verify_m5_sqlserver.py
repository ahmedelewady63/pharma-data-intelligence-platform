"""Connect to the configured M5 SQL Server and verify its four output tables."""

from __future__ import annotations

import sys

from streaming.pipeline import default_target
from streaming.sinks import COLUMNS, SqlServerSink, make_sink, parse_mssql_target


def main() -> int:
    target = default_target("")
    if not target:
        print("Set SQLSERVER_CONNECTION_STRING in .env (or DATABASE_URL) first.", file=sys.stderr)
        return 2

    try:
        sink = make_sink(target)
        if not isinstance(sink, SqlServerSink):
            print("Configured target is not SQL Server; check .env settings.", file=sys.stderr)
            return 2

        expected = {table: [name for name, _ in columns] for table, columns in COLUMNS.items()}
        with sink._connect() as connection:  # noqa: SLF001 - this script is a schema smoke check
            cursor = connection.cursor()
            cursor.execute(
                "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = 'dbo' ORDER BY TABLE_NAME, ORDINAL_POSITION"
            )
            actual: dict[str, list[str]] = {}
            for table, column in cursor.fetchall():
                actual.setdefault(table, []).append(column)

        missing = [table for table in expected if table not in actual]
        mismatched = [
            table for table, columns in expected.items() if actual.get(table) != columns
        ]
        args = parse_mssql_target(target)
        if missing or mismatched:
            print(
                f"Connected to SQL Server database {args['database']!r}, "
                "but the schema is incomplete."
            )
            if missing:
                print("Missing tables:", ", ".join(missing))
            for table in mismatched:
                print(f"Column mismatch in {table}: {actual.get(table, [])}")
            return 1

        print(f"Connected to SQL Server database {args['database']!r}.")
        for table in expected:
            print(f"dbo.{table}: {sink.count(table)} rows; columns OK")
        return 0
    except Exception as error:  # show the connection/SQL error, never print connection values
        print(f"SQL Server verification failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
