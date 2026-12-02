import json
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import ArrayType, DoubleType, IntegerType, StringType  # noqa: E402

from streaming.schema import EVENT_SCHEMA  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def load_event_schema():
    return json.loads((ROOT / "contracts" / "event_schema.json").read_text(encoding="utf-8"))


def expected_spark_type(prop):
    json_type = prop["type"]
    if isinstance(json_type, list):
        json_type = next(t for t in json_type if t != "null")
    if json_type == "string":
        return StringType()
    if json_type == "integer":
        return IntegerType()
    if json_type == "number":
        return DoubleType()
    if json_type == "array":
        return ArrayType(expected_spark_type(prop["items"]))
    raise ValueError(f"unsupported json type: {json_type}")


def test_field_names_match_contract():
    props = load_event_schema()["properties"]
    assert set(EVENT_SCHEMA.fieldNames()) == set(props)


def test_field_types_match_contract():
    props = load_event_schema()["properties"]
    for field in EVENT_SCHEMA.fields:
        assert field.dataType == expected_spark_type(props[field.name]), field.name


def test_required_fields_exist_in_schema():
    required = load_event_schema()["required"]
    assert set(required) <= set(EVENT_SCHEMA.fieldNames())
