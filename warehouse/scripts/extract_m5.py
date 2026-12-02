"""Extract M5's streaming output tables from SQL Server into Parquet for dbt.

M5 (Spark streaming) writes four tables: processed, rejected, needs_review, metrics.
M5 writes them by upsert on event_id (batch_id for metrics), so rows can be REPLACED
after the first write. This script therefore reloads each table in full on every run
(it does not append). Output: $DIR_DATA/processed/m5/m5_<table>.parquet

Connection: SQLSERVER_CONNECTION_STRING from the environment or from a .env file
(first found: --env-file, ./.env, <warehouse>/.env, <repo root>/.env). Accepts the
same ODBC-style text as M5, with either SQL login or Windows Trusted_Connection.
The string is never printed or logged.

    SQLSERVER_CONNECTION_STRING=Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=pharma_project;UID=...;PWD=...;Encrypt=no

pymssql is used for SQL logins and mssql:// URLs. Windows authentication uses pyodbc
and the installed Microsoft ODBC Driver 18. The mssql://user:pass@host:port/db form
is also accepted for SQL logins.

Other modes
  --sqlite FILE        read M5's SQLite fallback file (or a test fixture) instead of SQL Server
  --empty-if-missing   write empty, correctly typed files for any table file that does not
                       exist yet (used by the sample build so dbt always has the 4 sources)
"""
from __future__ import annotations

import argparse
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.parquet as pq

# M5 contract (streaming/sinks.py COLUMNS). TEXT -> string, REAL -> double, INTEGER -> int64.
TABLES: dict[str, tuple[tuple[str, pa.DataType], ...]] = {
    "processed": (
        ("event_id", pa.string()),
        ("original_drug_name", pa.string()),
        ("match_status", pa.string()),
        ("matched_drug_id", pa.string()),
        ("confidence_score", pa.float64()),
        ("matching_evidence", pa.string()),
        ("quality_status", pa.string()),
        ("processed_at", pa.string()),
        ("batch_id", pa.int64()),
    ),
    "rejected": (
        ("event_id", pa.string()),
        ("drugname", pa.string()),
        ("quality_status", pa.string()),
        ("issues", pa.string()),
        ("raw_record", pa.string()),
        ("processed_at", pa.string()),
        ("batch_id", pa.int64()),
    ),
    "needs_review": (
        ("event_id", pa.string()),
        ("original_drug_name", pa.string()),
        ("review_reason", pa.string()),
        ("match_status", pa.string()),
        ("quality_status", pa.string()),
        ("processed_at", pa.string()),
        ("batch_id", pa.int64()),
    ),
    "metrics": (
        ("batch_id", pa.int64()),
        ("input_rows", pa.int64()),
        ("duplicate_rows", pa.int64()),
        ("already_seen_rows", pa.int64()),
        ("processed_rows", pa.int64()),
        ("rejected_rows", pa.int64()),
        ("needs_review_rows", pa.int64()),
        ("duration_ms", pa.int64()),
        ("processed_at", pa.string()),
    ),
}
CHUNK = 50_000
ENV_NAME = "SQLSERVER_CONNECTION_STRING"


class ExtractError(Exception):
    """A problem with a readable message that never contains the connection string."""


# ---------------------------------------------------------------- connection string
def read_env_file(path: Path, name: str) -> str | None:
    """Value of NAME in a .env file. Values may contain ';', '=', '{', '}'."""
    if not path.is_file():
        return None
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key.lower().startswith("export "):
            key = key[7:].strip()
        if key != name:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        return value or None
    return None


def find_connection_string(env_file: str | None) -> str | None:
    value = os.environ.get(ENV_NAME)
    if value:
        return value
    here = Path(__file__).resolve().parent.parent  # warehouse/
    candidates = [Path(env_file)] if env_file else [Path.cwd() / ".env", here / ".env", here.parent / ".env"]
    for path in candidates:
        value = read_env_file(path, ENV_NAME)
        if value:
            return value
    return None


def _split_odbc(text: str) -> list[str]:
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


def parse_connection_string(text: str) -> dict[str, Any]:
    """ODBC text or mssql:// URL -> keyword arguments for pymssql.connect."""
    text = text.strip()
    if text.lower().startswith(("mssql://", "sqlserver://")):
        parts = urlparse(text.replace("sqlserver://", "mssql://", 1))
        return {
            "server": parts.hostname or "localhost",
            "port": str(parts.port or 1433),
            "user": unquote(parts.username or ""),
            "password": unquote(parts.password or ""),
            "database": unquote(parts.path.lstrip("/")) or "master",
        }
    values: dict[str, str] = {}
    for part in _split_odbc(text):
        if "=" not in part:
            continue
        key, _, value = part.partition("=")
        value = value.strip()
        if value.startswith("{") and value.endswith("}"):
            value = value[1:-1]
        values[key.strip().lower().replace(" ", "")] = value
    if is_windows_auth(text):
        raise ExtractError("Windows authentication must use the ODBC connection path.")
    server = values.get("server") or values.get("address") or values.get("datasource") or ""
    server = server.removeprefix("tcp:")
    port = None
    if "," in server:
        server, _, port = server.partition(",")
    elif ":" in server:
        server, _, port = server.partition(":")
    args: dict[str, Any] = {
        "server": server or "localhost",
        "user": values.get("uid") or values.get("userid") or "",
        "password": values.get("pwd") or values.get("password") or "",
        "database": values.get("database") or values.get("initialcatalog") or "master",
    }
    if port:
        args["port"] = port.strip()
    elif "\\" not in server:
        args["port"] = "1433"
    if not args["user"] or not args["password"]:
        raise ExtractError("The connection string has no UID/PWD (SQL login is required).")
    return args


def is_windows_auth(text: str) -> bool:
    """Whether an ODBC connection string requests Windows integrated authentication."""
    if text.lower().startswith(("mssql://", "sqlserver://")):
        return False
    values = {}
    for part in _split_odbc(text):
        if "=" not in part:
            continue
        key, _, value = part.partition("=")
        values[key.strip().lower().replace(" ", "")] = value.strip().strip("{}").lower()
    return values.get("trusted_connection") in ("yes", "true") or values.get(
        "integratedsecurity"
    ) in ("yes", "true", "sspi")


def redact(message: str, args: dict[str, Any] | None) -> str:
    """Remove the password and user from an error text before showing it."""
    if args:
        for key in ("password", "user"):
            secret = str(args.get(key) or "")
            if len(secret) >= 3:
                message = message.replace(secret, "***")
    return message


# ---------------------------------------------------------------- reading rows
def _clean(value: Any, kind: pa.DataType) -> Any:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8", errors="replace")
    if pa.types.is_string(kind):
        return value if isinstance(value, str) else str(value)
    if pa.types.is_floating(kind):
        return float(value)
    if pa.types.is_integer(kind):
        return int(value)
    return value


def write_table(table: str, batches, out_dir: Path) -> int:
    """Stream row batches into <out_dir>/m5_<table>.parquet (atomic replace). Returns rows."""
    cols = TABLES[table]
    schema = pa.schema([pa.field(n, t) for n, t in cols])
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"m5_{table}.parquet"
    tmp = out_dir / f".m5_{table}.parquet.tmp"
    total = 0
    with pq.ParquetWriter(tmp, schema, compression="zstd") as writer:
        wrote_any = False
        for rows in batches:
            data = {
                n: [_clean(r[i], t) for r in rows] for i, (n, t) in enumerate(cols)
            }
            writer.write_table(pa.table(data, schema=schema))
            total += len(rows)
            wrote_any = True
        if not wrote_any:
            writer.write_table(pa.table({n: [] for n, _ in cols}, schema=schema))
    os.replace(tmp, final)
    return total


def select_sql(table: str) -> str:
    names = ", ".join(n for n, _ in TABLES[table])
    return f"SELECT {names} FROM {table}"


def _fetch_batches(cursor):
    while True:
        rows = cursor.fetchmany(CHUNK)
        if not rows:
            return
        yield rows


def extract_sqlserver(conn_text: str, out_dir: Path, tables: list[str]) -> dict[str, int]:
    windows_auth = is_windows_auth(conn_text)
    args = {"server": "Windows-authenticated SQL Server", "database": "pharma_project"} if windows_auth else parse_connection_string(conn_text)
    counts: dict[str, int] = {}
    try:
        if windows_auth:
            try:
                import pyodbc
            except ImportError as error:
                raise ExtractError(
                    "pyodbc is not installed. On Windows run: pip install pyodbc"
                ) from error
            con = pyodbc.connect(conn_text, timeout=15)
        else:
            try:
                import pymssql
            except ImportError as error:
                raise ExtractError("pymssql is not installed. Run: pip install pymssql") from error
            con = pymssql.connect(
                **{k: v for k, v in args.items() if v not in (None, "")},
                login_timeout=15,
                timeout=300,
            )
    except Exception as error:  # noqa: BLE001
        text = redact(str(error), args)
        if "20009" in text or "unavailable" in text.lower() or "refused" in text.lower():
            hint = ("server not reachable: check host and port, that SQL Server is running, "
                    "and that TCP/IP is enabled for it")
        elif "18456" in text or "login failed" in text.lower():
            hint = "login failed: check the SQL login or Windows account and database name"
        else:
            hint = text.replace("\n", " ")[:200]
        raise ExtractError(
            f"Could not connect to SQL Server at {args['server']}:{args.get('port', '-')} "
            f"database {args['database']}: {hint}"
        ) from None
    try:
        cur = con.cursor()
        for table in tables:
            try:
                cur.execute(select_sql(table))
            except Exception as error:  # noqa: BLE001
                raise ExtractError(
                    f"Could not read table '{table}' (does M5 create it, and are the columns "
                    f"the agreed ones?): {redact(str(error).splitlines()[0][:300], args)}"
                ) from None
            counts[table] = write_table(table, _fetch_batches(cur), out_dir)
    finally:
        con.close()
    return counts


def extract_sqlite(path: Path, out_dir: Path, tables: list[str]) -> dict[str, int]:
    if not path.is_file():
        raise ExtractError(f"SQLite file not found: {path}")
    counts: dict[str, int] = {}
    # Path.as_uri() correctly escapes Windows drive letters and backslashes.
    con = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        for table in tables:
            try:
                cur = con.execute(select_sql(table))
            except sqlite3.Error as error:
                raise ExtractError(f"Could not read table '{table}': {error}") from None
            counts[table] = write_table(table, _fetch_batches(cur), out_dir)
    finally:
        con.close()
    return counts


def write_empty_if_missing(out_dir: Path) -> list[str]:
    created = []
    for table in TABLES:
        if not (out_dir / f"m5_{table}.parquet").exists():
            write_table(table, iter(()), out_dir)
            created.append(table)
    return created


def default_out_dir() -> Path:
    root = os.environ.get("DIR_DATA") or str(Path(__file__).resolve().parent.parent / "data")
    return Path(root) / "processed" / "m5"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out-dir", help="default: $DIR_DATA/processed/m5")
    p.add_argument("--env-file", help=f"file holding {ENV_NAME} (default: ./.env, warehouse/.env, repo/.env)")
    p.add_argument("--sqlite", help="read this SQLite file instead of SQL Server")
    p.add_argument("--empty-if-missing", action="store_true",
                   help="only create empty typed files for missing tables, then stop")
    p.add_argument("--if-configured", action="store_true",
                   help="if no connection string is set anywhere, create empty typed files and exit 0 "
                        "(sample/Docker demo). A set-but-wrong string still fails.")
    p.add_argument("--tables", nargs="+", choices=list(TABLES), default=list(TABLES))
    ns = p.parse_args(argv)
    out_dir = Path(ns.out_dir) if ns.out_dir else default_out_dir()
    try:
        if ns.empty_if_missing:
            created = write_empty_if_missing(out_dir)
            print(f"m5 sources: created empty files for {created or 'nothing (all present)'} in {out_dir}")
            return 0
        if ns.sqlite:
            counts = extract_sqlite(Path(ns.sqlite), out_dir, ns.tables)
            origin = "SQLite file"
        else:
            conn = find_connection_string(ns.env_file)
            if not conn and ns.if_configured:
                created = write_empty_if_missing(out_dir)
                print(f"extract_m5: {ENV_NAME} not set; SQL Server skipped, empty files for {created or 'none needed'}")
                return 0
            if not conn:
                raise ExtractError(
                    f"{ENV_NAME} not found. Put one line in the .env file next to the "
                    f"warehouse folder's README (see README, 'M5 streaming results') or set it "
                    f"as an environment variable."
                )
            counts = extract_sqlserver(conn, out_dir, ns.tables)
            origin = "SQL Server"
    except ExtractError as error:
        print(f"extract_m5: {error}", file=sys.stderr)
        return 2
    summary = ", ".join(f"{t}={n}" for t, n in counts.items())
    print(f"extract_m5: read from {origin}: {summary} -> {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
