"""Self-test for extract_m5.py (no SQL Server needed, no pytest needed):  python scripts/selftest_extract_m5.py"""
import sys, tempfile, types
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import extract_m5 as x
import make_m5_fixture as fx
import pyarrow.parquet as pq

def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        raise SystemExit(1)

# 1. ODBC string parsing (M5's documented example, a ';' inside a {braced} password, named instance)
a = x.parse_connection_string("Driver={ODBC Driver 18 for SQL Server};Server=localhost,1433;Database=pharma_project;UID=sa;PWD={p;w=d};Encrypt=no")
check("odbc host/port/db/user", (a["server"], a["port"], a["database"], a["user"]) == ("localhost", "1433", "pharma_project", "sa"))
check("odbc braced password with ';'", a["password"] == "p;w=d")
check("named instance gets no port", "port" not in x.parse_connection_string("Server=PC\\SQLEXPRESS;Database=d;UID=u;PWD=p"))
check("mssql url", x.parse_connection_string("mssql://u:p%40ss@h:1444/db")["password"] == "p@ss")
check("windows auth detected", x.is_windows_auth("Server=h;Database=d;Trusted_Connection=yes"))
check("SQL auth not treated as Windows auth", not x.is_windows_auth("Server=h;Database=d;UID=u;PWD=p"))
check("redact", "secret123" not in x.redact("login failed for secret123", {"password": "secret123", "user": "sa"}))

# 2. .env reading (value contains ';', '=', quotes)
with tempfile.TemporaryDirectory() as d:
    d = Path(d)
    env = d / ".env"
    env.write_text('# c\nDIR_DATA=./data\nSQLSERVER_CONNECTION_STRING="Driver={X};Server=h,1;Database=db;UID=u;PWD=p=1"\n')
    check(".env value", x.read_env_file(env, x.ENV_NAME) == "Driver={X};Server=h,1;Database=db;UID=u;PWD=p=1")

    # 3. SQLite fixture -> parquet, schema and counts
    db = d / "fx.db"; fx.build(db)
    out = d / "out"
    counts = x.extract_sqlite(db, out, list(x.TABLES))
    check("row counts", counts == {"processed": 7, "rejected": 2, "needs_review": 3, "metrics": 2})
    t = pq.read_table(out / "m5_processed.parquet")
    check("types", str(t.schema.field("confidence_score").type) == "double" and str(t.schema.field("batch_id").type) == "int64")
    # full reload replaces (upsert semantics): change a row, re-extract, no duplicates
    import sqlite3
    c = sqlite3.connect(db); c.execute("UPDATE processed SET match_status='MATCHED' WHERE event_id='1002-1'"); c.commit(); c.close()
    x.extract_sqlite(db, out, ["processed"])
    t = pq.read_table(out / "m5_processed.parquet").to_pylist()
    check("reload replaces, no dupes", len(t) == 7 and [r for r in t if r["event_id"] == "1002-1"][0]["match_status"] == "MATCHED")
    # empty-if-missing never overwrites
    x.write_empty_if_missing(out)
    check("empty-if-missing keeps data", pq.read_table(out / "m5_processed.parquet").num_rows == 7)
    empty = d / "e"; x.write_empty_if_missing(empty)
    check("empty files typed", pq.read_table(empty / "m5_metrics.parquet").num_rows == 0)

    # 4. SQL Server path with a fake pymssql (checks the call, the SELECTs, and no secret in errors)
    seen = {}
    class Cur:
        def execute(self, sql): seen.setdefault("sql", []).append(sql); self.t = sql.split()[-1]
        def fetchmany(self, n):
            if self.t in seen.setdefault("done", set()): return []
            seen["done"].add(self.t)
            return [(1,) * 0 or tuple(None if i else "e1" for i in range(len(x.TABLES[self.t])))] if self.t != "metrics" else [(0, 1, 0, 0, 1, 0, 0, 5, "2026-11-29T14:00:00+00:00")]
    class Con:
        def cursor(self): return Cur()
        def close(self): seen["closed"] = True
    fake = types.ModuleType("pymssql")
    def connect(**kw): seen["kw"] = kw; return Con()
    fake.connect = connect
    sys.modules["pymssql"] = fake
    cn = x.extract_sqlserver("Driver={X};Server=h,1433;Database=pharma_project;UID=u;PWD=topsecret;Encrypt=no", d / "ss", list(x.TABLES))
    check("sqlserver path reads 4 tables", set(cn) == set(x.TABLES) and len(seen["sql"]) == 4 and seen["closed"])
    check("sqlserver connect args", seen["kw"]["database"] == "pharma_project" and seen["kw"]["port"] == "1433")

    # 5. Windows integrated authentication uses pyodbc and passes the original ODBC string.
    odbc_seen = {}
    class OdbcCon(Con):
        pass
    fake_odbc = types.ModuleType("pyodbc")
    def odbc_connect(connection_string, timeout):
        odbc_seen["connection_string"] = connection_string
        odbc_seen["timeout"] = timeout
        return OdbcCon()
    fake_odbc.connect = odbc_connect
    sys.modules["pyodbc"] = fake_odbc
    trusted = "Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes"
    cn = x.extract_sqlserver(trusted, d / "windows-auth", list(x.TABLES))
    check("Windows auth extracts all four tables", set(cn) == set(x.TABLES))
    check("Windows auth uses pyodbc string", odbc_seen["connection_string"] == trusted and odbc_seen["timeout"] == 15)

    def bad(**kw): raise RuntimeError("Login failed for user u password topsecret")
    fake.connect = bad
    try:
        x.extract_sqlserver("Server=h,1;Database=d;UID=u;PWD=topsecret", d / "x", ["processed"]); check("conn error", False)
    except x.ExtractError as e:
        check("password never in error text", "topsecret" not in str(e))
print("ALL OK")
