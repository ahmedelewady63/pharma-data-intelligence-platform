import pytest

from dataguard.profiling import profile_records

RECORDS = [
    {"primaryid": "1", "drug_seq": "1", "drugname": "ASPIRIN"},
    {"primaryid": "1", "drug_seq": "1", "drugname": "ASPIRIN"},
    {"primaryid": "2", "drug_seq": "1", "drugname": ""},
    {"primaryid": "3", "drug_seq": "1", "drugname": None},
]


def test_row_count_and_missing_values():
    report = profile_records(RECORDS)
    assert report["row_count"] == 4
    assert report["columns"]["drugname"]["missing_count"] == 2
    assert report["columns"]["drugname"]["missing_pct"] == 50.0
    assert report["columns"]["primaryid"]["missing_count"] == 0


def test_duplicates_by_key_and_by_full_row():
    assert profile_records(RECORDS, ["primaryid", "drug_seq"])["duplicate_rows"] == 1
    assert profile_records(RECORDS)["duplicate_rows"] == 1


def test_empty_batch():
    report = profile_records([])
    assert report["row_count"] == 0
    assert report["duplicate_rows"] == 0


def test_none_is_not_the_text_none():
    rows = [{"id": None}, {"id": "None"}]
    assert profile_records(rows, ["id"])["duplicate_rows"] == 0


def test_number_is_not_text():
    rows = [{"id": 1}, {"id": "1"}]
    assert profile_records(rows, ["id"])["duplicate_rows"] == 0
    assert profile_records([{"id": 1}, {"id": 1}], ["id"])["duplicate_rows"] == 1


def test_nested_values_ignore_dict_key_order():
    rows = [{"id": {"a": 1, "b": [1, 2]}}, {"id": {"b": [1, 2], "a": 1}}]
    assert profile_records(rows, ["id"])["duplicate_rows"] == 1
    other = [{"id": {"a": 1}}, {"id": {"a": 2}}]
    assert profile_records(other, ["id"])["duplicate_rows"] == 0


def test_two_records_missing_the_key_are_duplicates_only_if_column_exists():
    rows = [{"id": "1", "x": "a"}, {"x": "b"}, {"x": "c"}]
    # id exists in the data; the two rows without it share the same (absent) value
    assert profile_records(rows, ["id"])["duplicate_rows"] == 1


def test_unknown_key_column_raises():
    with pytest.raises(ValueError):
        profile_records(RECORDS, ["primary_id"])


def test_empty_or_repeated_key_columns_raise():
    with pytest.raises(ValueError):
        profile_records(RECORDS, [])
    with pytest.raises(ValueError):
        profile_records(RECORDS, ["primaryid", "primaryid"])


def test_missing_pct_rounding_and_blank_strings():
    rows = [{"a": " "}, {"a": "x"}, {"a": "y"}]
    assert profile_records(rows)["columns"]["a"]["missing_pct"] == 33.33
