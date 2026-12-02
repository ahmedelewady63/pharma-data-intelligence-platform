import os

import pytest

from streaming.sinks import COLUMNS, create_table_sql, make_sink, mssql_upsert_sql, parse_mssql_url

MSSQL = os.environ.get("MSSQL_TEST_URL")


def test_mssql_create_table_has_bounded_key_and_max_text():
    sql = create_table_sql("processed", "mssql")
    assert "event_id NVARCHAR(450) PRIMARY KEY" in sql
    assert "matching_evidence NVARCHAR(MAX)" in sql
    assert "confidence_score FLOAT" in sql and "batch_id BIGINT" in sql
    assert sql.startswith("IF OBJECT_ID('dbo.processed', 'U') IS NULL CREATE TABLE dbo.processed")


def test_mssql_metrics_key_is_integer():
    assert "batch_id BIGINT PRIMARY KEY" in create_table_sql("metrics", "mssql")


def test_mssql_upsert_parameter_count_matches_write_order():
    for table, cols in COLUMNS.items():
        n = len(cols)
        # UPDATE: (n-1) values + 1 key; INSERT: n values
        assert mssql_upsert_sql(table).count("%s") == (n - 1) + 1 + n


def test_parse_mssql_url():
    args = parse_mssql_url("mssql://sa:P%40ss!@host.example:1444/pharma")
    assert args == {
        "server": "host.example",
        "port": "1444",
        "user": "sa",
        "password": "P@ss!",
        "database": "pharma",
    }
    assert parse_mssql_url("mssql://sa:x@localhost")["port"] == "1433"


@pytest.mark.skipif(not MSSQL, reason="set MSSQL_TEST_URL to test SQL Server")
def test_sqlserver_upsert():
    sink = make_sink(MSSQL)
    with sink._connect() as con:
        cur = con.cursor()
        for t in COLUMNS:
            cur.execute(f"DROP TABLE IF EXISTS {t}")
        con.commit()
    sink = make_sink(MSSQL)
    row = {
        "event_id": "e1",
        "original_drug_name": "A",
        "match_status": "UNMATCHED",
        "matched_drug_id": None,
        "confidence_score": 0.0,
        "matching_evidence": "[]",
        "quality_status": "ACCEPTED",
        "processed_at": "t",
        "batch_id": 0,
    }
    try:
        sink.write("processed", [row, {**row, "event_id": "e2"}])
        sink.write("processed", [{**row, "original_drug_name": "B"}, {**row, "event_id": "e3"}])
        assert sink.count("processed") == 3
        assert sink.known_ids(["e1", "e9"]) == {"e1"}
    finally:
        with sink._connect() as con:
            cur = con.cursor()
            for t in COLUMNS:
                cur.execute(f"DROP TABLE IF EXISTS {t}")
            con.commit()


def test_odbc_string_sql_login():
    from streaming.sinks import looks_like_odbc, parse_odbc_connection_string

    text = (
        "Driver={ODBC Driver 18 for SQL Server};Server=tcp:db.local,1444;"
        "Database=pharma_project;UID=sa;PWD={p;w=1};Encrypt=no"
    )
    assert looks_like_odbc(text)
    assert parse_odbc_connection_string(text) == {
        "server": "db.local",
        "user": "sa",
        "password": "p;w=1",
        "database": "pharma_project",
        "port": "1444",
        "encryption": "off",
    }


def test_odbc_encrypt_yes_requires_tls():
    from streaming.sinks import parse_odbc_connection_string

    args = parse_odbc_connection_string(
        "Server=localhost,1433;Database=pharma_project;UID=user;PWD=pass;Encrypt=yes"
    )
    assert args["encryption"] == "require"


def test_odbc_default_port_and_named_instance():
    from streaming.sinks import parse_odbc_connection_string

    a = parse_odbc_connection_string("Server=localhost;Database=d;UID=u;PWD=p")
    assert a["port"] == "1433"
    b = parse_odbc_connection_string(r"Server=PC\SQLEXPRESS;Database=d;UID=u;PWD=p")
    assert b["server"] == r"PC\SQLEXPRESS" and "port" not in b


def test_mssql_upsert_supports_pyodbc_placeholders():
    sql = mssql_upsert_sql("processed", "?")
    assert sql.count("?") == len(COLUMNS["processed"]) * 2
    assert "%s" not in sql


def test_odbc_windows_authentication():
    from streaming.sinks import parse_odbc_connection_string, pyodbc_connection_string

    args = parse_odbc_connection_string(
        "Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=pharma_project;"
        "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes"
    )
    assert args == {
        "server": "localhost",
        "database": "pharma_project",
        "trusted_connection": True,
        "driver": "ODBC Driver 18 for SQL Server",
        "trust_server_certificate": "yes",
        "port": "1433",
        "encrypt": "yes",
    }
    rendered = pyodbc_connection_string(args)
    assert "Trusted_Connection=yes" in rendered
    assert "DRIVER={ODBC Driver 18 for SQL Server}" in rendered
    assert "SERVER=localhost,1433" in rendered
    assert "UID=" not in rendered and "PWD=" not in rendered


def test_dotenv_and_default_target(tmp_path, monkeypatch):
    pytest.importorskip("pyspark")
    from streaming.pipeline import default_target, read_dotenv_value

    env = tmp_path / ".env"
    env.write_text("# c\nSQLSERVER_CONNECTION_STRING='Server=x;Database=d;UID=u;PWD=p'\n")
    assert read_dotenv_value("SQLSERVER_CONNECTION_STRING", str(env)).startswith("Server=x")
    assert read_dotenv_value("NOPE", str(env)) is None
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("SQLSERVER_CONNECTION_STRING", raising=False)
    assert default_target("fallback").startswith("Server=x")
    monkeypatch.setenv("DATABASE_URL", "postgresql://a")
    assert default_target("fallback") == "postgresql://a"
