"""Output sinks (the database). One table per output, written by upsert on the key column.

A restart can replay a micro-batch. Because every write is an upsert keyed by event_id
(batch_id for metrics), replaying never creates a duplicate row (idempotent writes).

Targets (same write/count/known_ids interface):
- SqliteSink    : a file; no setup; used when nothing else is configured.
- PostgresSink  : PostgreSQL via DATABASE_URL=postgresql://user:password@host:port/dbname
- SqlServerSink : SQL Server via DATABASE_URL=mssql://user:password@host:port/dbname
                  or an ODBC connection string (SQLSERVER_CONNECTION_STRING); supports
                  SQL Login via pymssql or Windows Authentication via pyodbc on Windows
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Sequence

# (column, neutral type). Neutral types are mapped per database below. First column = key.
COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "processed": (
        ("event_id", "TEXT"),
        ("original_drug_name", "TEXT"),
        ("match_status", "TEXT"),
        ("matched_drug_id", "TEXT"),
        ("confidence_score", "REAL"),
        ("matching_evidence", "TEXT"),
        ("quality_status", "TEXT"),
        ("processed_at", "TEXT"),
        ("batch_id", "INTEGER"),
    ),
    "rejected": (
        ("event_id", "TEXT"),
        ("drugname", "TEXT"),
        ("quality_status", "TEXT"),
        ("issues", "TEXT"),
        ("raw_record", "TEXT"),
        ("processed_at", "TEXT"),
        ("batch_id", "INTEGER"),
    ),
    "needs_review": (
        ("event_id", "TEXT"),
        ("original_drug_name", "TEXT"),
        ("review_reason", "TEXT"),
        ("match_status", "TEXT"),
        ("quality_status", "TEXT"),
        ("processed_at", "TEXT"),
        ("batch_id", "INTEGER"),
    ),
    "metrics": (
        ("batch_id", "INTEGER"),
        ("input_rows", "INTEGER"),
        ("duplicate_rows", "INTEGER"),
        ("already_seen_rows", "INTEGER"),
        ("processed_rows", "INTEGER"),
        ("rejected_rows", "INTEGER"),
        ("needs_review_rows", "INTEGER"),
        ("duration_ms", "INTEGER"),
        ("processed_at", "TEXT"),
    ),
}

SQL_TYPES = {
    "sqlite": {"TEXT": "TEXT", "REAL": "REAL", "INTEGER": "INTEGER"},
    "postgres": {"TEXT": "TEXT", "REAL": "DOUBLE PRECISION", "INTEGER": "BIGINT"},
    # NVARCHAR(MAX) cannot be a primary key, so the key column gets a bounded type (see below)
    "mssql": {"TEXT": "NVARCHAR(MAX)", "REAL": "FLOAT", "INTEGER": "BIGINT"},
}
MSSQL_KEY_TYPE = "NVARCHAR(450)"


def key_column(table: str) -> str:
    return COLUMNS[table][0][0]


def column_names(table: str) -> list[str]:
    return [name for name, _ in COLUMNS[table]]


def create_table_sql(table: str, dialect: str) -> str:
    types = SQL_TYPES[dialect]
    cols = []
    for i, (name, kind) in enumerate(COLUMNS[table]):
        sql_type = (
            MSSQL_KEY_TYPE if dialect == "mssql" and i == 0 and kind == "TEXT" else types[kind]
        )
        cols.append(f"{name} {sql_type}{' PRIMARY KEY' if i == 0 else ''}")
    if dialect == "mssql":
        return (
            f"IF OBJECT_ID('dbo.{table}', 'U') IS NULL "
            f"CREATE TABLE dbo.{table} ({', '.join(cols)})"
        )
    return f"CREATE TABLE IF NOT EXISTS {table} ({', '.join(cols)})"


class SqliteSink:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.path) as con:
            for table in COLUMNS:
                con.execute(create_table_sql(table, "sqlite"))

    def write(self, table: str, rows: Sequence[dict[str, Any]]) -> None:
        if not rows:
            return
        names = column_names(table)
        sql = (
            f"INSERT OR REPLACE INTO {table} ({', '.join(names)}) "
            f"VALUES ({', '.join('?' for _ in names)})"
        )
        with sqlite3.connect(self.path) as con:
            con.executemany(sql, [tuple(row.get(n) for n in names) for row in rows])

    def count(self, table: str) -> int:
        with sqlite3.connect(self.path) as con:
            return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def known_ids(self, event_ids: Sequence[str]) -> set[str]:
        """Which of these event_ids were already written (processed or rejected)?"""
        found: set[str] = set()
        ids = list(event_ids)
        with sqlite3.connect(self.path) as con:
            for start in range(0, len(ids), 500):
                chunk = ids[start : start + 500]
                marks = ", ".join("?" for _ in chunk)
                for table in ("processed", "rejected"):
                    sql = f"SELECT event_id FROM {table} WHERE event_id IN ({marks})"
                    found.update(r[0] for r in con.execute(sql, chunk))
        return found


class PostgresSink:
    def __init__(self, url: str):
        try:
            import psycopg
        except ImportError as error:
            raise RuntimeError("Install requirements/streaming.txt (psycopg) first.") from error
        self._psycopg = psycopg
        self.url = url
        with psycopg.connect(url) as con:
            for table in COLUMNS:
                con.execute(create_table_sql(table, "postgres"))

    def write(self, table: str, rows: Sequence[dict[str, Any]]) -> None:
        if not rows:
            return
        names = column_names(table)
        updates = ", ".join(f"{n} = EXCLUDED.{n}" for n in names[1:])
        sql = (
            f"INSERT INTO {table} ({', '.join(names)}) VALUES ({', '.join('%s' for _ in names)}) "
            f"ON CONFLICT ({key_column(table)}) DO UPDATE SET {updates}"
        )
        with self._psycopg.connect(self.url) as con:
            with con.cursor() as cur:
                cur.executemany(sql, [tuple(row.get(n) for n in names) for row in rows])

    def count(self, table: str) -> int:
        with self._psycopg.connect(self.url) as con:
            return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def known_ids(self, event_ids: Sequence[str]) -> set[str]:
        ids = list(event_ids)
        if not ids:
            return set()
        found: set[str] = set()
        with self._psycopg.connect(self.url) as con:
            for table in ("processed", "rejected"):
                sql = f"SELECT event_id FROM {table} WHERE event_id = ANY(%s)"
                found.update(_text(r[0]) for r in con.execute(sql, (ids,)))
        return found


def mssql_upsert_sql(table: str, placeholder: str = "%s") -> str:
    """UPDATE the row; if no row was changed, INSERT it. Parameter order: see SqlServerSink."""
    names = column_names(table)
    sets = ", ".join(f"{n} = {placeholder}" for n in names[1:])
    marks = ", ".join(placeholder for _ in names)
    return (
        f"UPDATE dbo.{table} SET {sets} WHERE {names[0]} = {placeholder}; "
        f"IF @@ROWCOUNT = 0 INSERT INTO dbo.{table} ({', '.join(names)}) VALUES ({marks})"
    )


def parse_mssql_url(url: str) -> dict[str, Any]:
    """mssql://user:password@host:port/database -> keyword arguments for pymssql.connect."""
    from urllib.parse import unquote, urlparse

    parts = urlparse(url)
    return {
        "server": parts.hostname or "localhost",
        "port": str(parts.port or 1433),
        "user": unquote(parts.username or ""),
        "password": unquote(parts.password or ""),
        "database": unquote(parts.path.lstrip("/")) or "master",
    }


def parse_odbc_connection_string(text: str) -> dict[str, Any]:
    """Parse ODBC-style text for pymssql SQL Login or pyodbc Windows Authentication.

    Example: Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=pharma_project;
    UID=sa;PWD=secret;Encrypt=no, or Trusted_Connection=yes for Windows Authentication.
    """
    values: dict[str, str] = {}
    for part in _split_odbc(text):
        if "=" not in part:
            continue
        key, _, value = part.partition("=")
        value = value.strip()
        if value.startswith("{") and value.endswith("}"):
            value = value[1:-1]
        values[key.strip().lower().replace(" ", "")] = value
    trusted_connection = values.get("trusted_connection", "").lower() in ("yes", "true") or (
        values.get("integratedsecurity", "").lower() in ("yes", "true", "sspi")
    )
    server = values.get("server") or values.get("address") or values.get("datasource") or ""
    server = server.removeprefix("tcp:")
    port = None
    if "," in server:
        server, _, port = server.partition(",")
    elif ":" in server:
        server, _, port = server.partition(":")
    args: dict[str, Any] = {
        "server": server or "localhost",
        "database": values.get("database") or values.get("initialcatalog") or "master",
    }
    if trusted_connection:
        args["trusted_connection"] = True
        args["driver"] = values.get("driver") or "ODBC Driver 18 for SQL Server"
        args["trust_server_certificate"] = values.get("trustservercertificate", "")
    else:
        args["user"] = values.get("uid") or values.get("userid") or ""
        args["password"] = values.get("pwd") or values.get("password") or ""
    if port:
        args["port"] = port.strip()
    elif "\\" not in server and not trusted_connection:
        args["port"] = "1433"
    encrypt = values.get("encrypt", "").lower()
    if encrypt in ("yes", "true"):
        args["encrypt" if trusted_connection else "encryption"] = (
            "yes" if trusted_connection else "require"
        )
    elif encrypt in ("no", "false"):
        args["encrypt" if trusted_connection else "encryption"] = (
            "no" if trusted_connection else "off"
        )
    return args


def _split_odbc(text: str) -> list[str]:
    """Split on ';' but not inside {braces} (a password may contain ';')."""
    parts, current, depth = [], [], 0
    for char in text:
        if char == "{":
            depth += 1
        elif char == "}":
            depth = max(0, depth - 1)
        if char == ";" and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    return [p.strip() for p in parts if p.strip()]


def looks_like_odbc(text: str) -> bool:
    lowered = text.lower()
    return ";" in text and (
        "server=" in lowered or "data source=" in lowered or "driver=" in lowered
    )


def parse_mssql_target(text: str) -> dict[str, Any]:
    """Accept both mssql://user:password@host:port/db and an ODBC connection string."""
    if text.startswith(("mssql://", "sqlserver://")):
        return parse_mssql_url(text.replace("sqlserver://", "mssql://", 1))
    return parse_odbc_connection_string(text)


def pyodbc_connection_string(args: dict[str, Any], database: str | None = None) -> str:
    """Build a pyodbc connection string from parsed Windows-authentication settings."""
    server = str(args["server"])
    port = args.get("port")
    if port and "\\" not in server and "," not in server:
        server = f"{server},{port}"
    parts = [
        f"DRIVER={{{args['driver']}}}",
        f"SERVER={server}",
        f"DATABASE={database or args['database']}",
        "Trusted_Connection=yes",
    ]
    if args.get("encrypt"):
        parts.append(f"Encrypt={args['encrypt']}")
    if args.get("trust_server_certificate"):
        parts.append(f"TrustServerCertificate={args['trust_server_certificate']}")
    return ";".join(parts)


class SqlServerSink:
    """SQL Server through pymssql (SQL Login) or pyodbc (Windows Authentication).

    Every write is one UPDATE-or-INSERT per row, so replaying a micro-batch is idempotent.
    The output tables are created if they do not exist.
    """

    def __init__(self, url: str):
        self.args = parse_mssql_target(url)
        self._trusted_connection = bool(self.args.get("trusted_connection"))
        if self._trusted_connection:
            try:
                import pyodbc
            except ImportError as error:
                raise RuntimeError(
                    "Windows Authentication needs pyodbc and Microsoft ODBC Driver 17 or 18 "
                    "for SQL Server. Install requirements/streaming.txt and the ODBC driver."
                ) from error
            self._pyodbc = pyodbc
            installed = pyodbc.drivers()
            if self.args["driver"] not in installed:
                sql_drivers = [d for d in installed if d in (
                    "ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"
                )]
                if sql_drivers:
                    self.args["driver"] = sql_drivers[0]
                else:
                    raise RuntimeError(
                        "Microsoft ODBC Driver 17 or 18 for SQL Server is required for Windows "
                        f"Authentication. Available SQL Server drivers: "
                        f"{[d for d in installed if 'SQL Server' in d]}"
                    )
        else:
            try:
                import pymssql
            except ImportError as error:
                raise RuntimeError("Install requirements/streaming.txt (pymssql) first.") from error
            self._pymssql = pymssql
        self._ensure_database()
        with self._connect() as con:
            cur = con.cursor()
            for table in COLUMNS:
                cur.execute(create_table_sql(table, "mssql"))
            con.commit()

    def _connect(self, database: str | None = None, autocommit: bool = False):
        if self._trusted_connection:
            connection_string = pyodbc_connection_string(self.args, database)
            return self._pyodbc.connect(connection_string, autocommit=autocommit)
        args = {k: v for k, v in self.args.items() if v not in (None, "")}
        args.pop("trusted_connection", None)
        args.pop("driver", None)
        args.pop("trust_server_certificate", None)
        args.pop("encrypt", None)
        if database:
            args["database"] = database
        return self._pymssql.connect(**args, autocommit=autocommit)

    def _ensure_database(self) -> None:
        name = self.args["database"]
        if name == "master":
            return
        try:
            with self._connect("master", autocommit=True) as con:
                con.cursor().execute(f"IF DB_ID('{name}') IS NULL CREATE DATABASE [{name}]")
        except Exception:  # noqa: BLE001  (no permission: the database must already exist)
            pass

    def write(self, table: str, rows: Sequence[dict[str, Any]]) -> None:
        if not rows:
            return
        names = column_names(table)
        placeholder = "?" if self._trusted_connection else "%s"
        sql = mssql_upsert_sql(table, placeholder)
        params = [
            tuple(row.get(n) for n in names[1:])
            + (row.get(names[0]),)
            + tuple(row.get(n) for n in names)
            for row in rows
        ]
        with self._connect() as con:
            con.cursor().executemany(sql, params)
            con.commit()

    def count(self, table: str) -> int:
        with self._connect() as con:
            cur = con.cursor()
            cur.execute(f"SELECT COUNT(*) FROM dbo.{table}")
            return cur.fetchone()[0]

    def known_ids(self, event_ids: Sequence[str]) -> set[str]:
        found: set[str] = set()
        ids = list(event_ids)
        with self._connect() as con:
            cur = con.cursor()
            for start in range(0, len(ids), 500):  # SQL Server allows ~2100 parameters
                chunk = ids[start : start + 500]
                placeholder = "?" if self._trusted_connection else "%s"
                marks = ", ".join(placeholder for _ in chunk)
                for table in ("processed", "rejected"):
                    cur.execute(
                        f"SELECT event_id FROM dbo.{table} WHERE event_id IN ({marks})", chunk
                    )
                    found.update(_text(r[0]) for r in cur.fetchall())
        return found


def _text(value: Any) -> str:
    """Some databases (SQL_ASCII encoding) hand text back as bytes; always give str."""
    return value.decode("utf-8") if isinstance(value, bytes) else value


def make_sink(target: str | Path):
    """Pick the sink from the target text.

    'postgresql://...' -> PostgresSink, 'mssql://...' -> SqlServerSink,
    'sqlite:///path' or a plain file path -> SqliteSink.
    """
    text = str(target)
    if text.startswith(("postgresql://", "postgres://")):
        return PostgresSink(text)
    if text.startswith(("mssql://", "sqlserver://")) or looks_like_odbc(text):
        return SqlServerSink(text)
    if text.startswith("sqlite:///"):
        text = text[len("sqlite:///") :]
    return SqliteSink(text)
