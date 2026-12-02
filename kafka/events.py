"""Read, validate, and build contract-shaped Kafka events."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SCHEMA = ROOT / "contracts" / "event_schema.json"


def load_validator(schema_path: Path = DEFAULT_SCHEMA) -> dict[str, Any]:
    with schema_path.open(encoding="utf-8") as stream:
        schema = json.load(stream)
    return schema


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    return False


def _schema_error(value: Any, schema: dict[str, Any], path: str = "event") -> str | None:
    expected = schema.get("type")
    if expected is not None:
        types = expected if isinstance(expected, list) else [expected]
        if not any(_matches_type(value, name) for name in types):
            return f"{path}: expected type {' or '.join(types)}"
    if "const" in schema and value != schema["const"]:
        return f"{path}: expected {schema['const']!r}"
    if "enum" in schema and value not in schema["enum"]:
        return f"{path}: value is not in the allowed set"
    if isinstance(value, dict):
        for required in schema.get("required", []):
            if required not in value:
                return f"{path}: missing required property {required!r}"
        props = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            extra = set(value) - set(props)
            if extra:
                return f"{path}: unexpected property {sorted(extra)[0]!r}"
        for key, item in value.items():
            if key in props:
                error = _schema_error(item, props[key], f"{path}.{key}")
                if error:
                    return error
    if isinstance(value, list) and "items" in schema:
        for index, item in enumerate(value):
            error = _schema_error(item, schema["items"], f"{path}[{index}]")
            if error:
                return error
    if isinstance(value, str) and schema.get("format") == "date-time":
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return f"{path}: expected ISO-8601 date-time"
        if parsed.tzinfo is None:
            return f"{path}: expected date-time with timezone"
    return None


def validation_error(event: Any, schema: dict[str, Any]) -> str | None:
    error = _schema_error(event, schema)
    if error:
        return error
    if isinstance(event, dict) and event.get("event_id") != (
        f"{event.get('primaryid')}-{event.get('drug_seq')}"
    ):
        return "event_id: expected '<primaryid>-<drug_seq>'"
    return None


def read_jsonl(path: Path) -> Iterator[tuple[int, Any, str | None]]:
    """Yield line number, parsed event, and JSON parse error (if any)."""
    with path.open(encoding="utf-8-sig") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            try:
                yield line_number, json.loads(line), None
            except json.JSONDecodeError as error:
                yield line_number, line.rstrip("\r\n"), f"invalid JSON: {error.msg}"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def iter_staging_events(staging_dir: Path, limit: int | None = None) -> Iterator[dict[str, Any]]:
    """Join FAERS staging tables in bounded batches and yield one event per drug row."""
    paths = {
        name: staging_dir / f"stg_faers_{name}.parquet"
        for name in ("demo", "drug", "reac", "outc")
    }
    missing = [str(path) for path in paths.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError("Missing FAERS staging files: " + ", ".join(missing))

    def sql_path(path: Path) -> str:
        return "'" + path.resolve().as_posix().replace("'", "''") + "'"

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 2")
        con.execute("SET preserve_insertion_order = false")
        drug_cursor = con.cursor()
        lookup = con.cursor()
        drug_cursor.execute(f"SELECT * FROM read_parquet({sql_path(paths['drug'])})")
        drug_columns = [item[0] for item in drug_cursor.description]
        count = 0
        while True:
            rows = drug_cursor.fetchmany(5000)
            if not rows:
                break
            drugs = [dict(zip(drug_columns, row, strict=True)) for row in rows]
            primaryids = list({drug["primaryid"] for drug in drugs})
            placeholders = "SELECT UNNEST(?)"

            def lookup_rows(query: str, ids: list[str]) -> list[tuple[Any, ...]]:
                return lookup.execute(query, [ids]).fetchall()

            demos = lookup_rows(
                f"SELECT * FROM read_parquet({sql_path(paths['demo'])}) "
                f"WHERE primaryid IN ({placeholders})",
                primaryids,
            )
            demo_columns = [row[0] for row in lookup.description]
            demo_by_id = {
                record["primaryid"]: record
                for record in (dict(zip(demo_columns, row, strict=True)) for row in demos)
            }
            reaction_rows = lookup_rows(
                f"SELECT primaryid, list(pt ORDER BY pt) AS reactions "
                f"FROM read_parquet({sql_path(paths['reac'])}) "
                f"WHERE primaryid IN ({placeholders}) GROUP BY primaryid",
                primaryids,
            )
            reaction_by_id = {primaryid: values for primaryid, values in reaction_rows}
            outcome_rows = lookup_rows(
                f"SELECT primaryid, list(outc_cod ORDER BY outc_cod) AS outcomes "
                f"FROM read_parquet({sql_path(paths['outc'])}) "
                f"WHERE primaryid IN ({placeholders}) GROUP BY primaryid",
                primaryids,
            )
            outcomes_by_id = {primaryid: values for primaryid, values in outcome_rows}

            for drug in drugs:
                record = {**drug, **demo_by_id.get(drug["primaryid"], {})}
                record = {
                    key: value.strip() if isinstance(value, str) else value
                    for key, value in record.items()
                }
                for field in ("event_dt", "fda_dt"):
                    if record.get(field) is not None:
                        record[field] = str(record[field]).strip()
                record["reactions"] = [
                    value.strip()
                    for value in reaction_by_id.get(drug["primaryid"], [])
                    if value and value.strip()
                ]
                record["outcomes"] = [
                    value.strip()
                    for value in outcomes_by_id.get(drug["primaryid"], [])
                    if value and value.strip()
                ]
                record["event_id"] = f"{record['primaryid']}-{record['drug_seq']}"
                record["schema_version"] = "1.0"
                record["source"] = "FAERS"
                record["produced_at"] = _utc_now()
                yield record
                count += 1
                if limit is not None and count >= limit:
                    return
    finally:
        con.close()
