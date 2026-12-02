from pathlib import Path

import pytest
import yaml

from dataguard.rules import DEFAULT_RULES_DIR, load_rules

ROOT = Path(__file__).resolve().parents[1]


def write_rules(folder: Path, name: str, text: str) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def test_default_rules_load_and_ids_are_unique():
    rules = load_rules()
    ids = [r.id for source in rules.values() for r in source.rules]
    assert len(ids) == len(set(ids))
    assert {"faers", "stg_nadac", "stg_faers_drug", "match_drug"} <= set(rules)


def test_not_null_rules_match_contracts_yaml():
    contracts = yaml.safe_load((ROOT / "contracts" / "contracts.yaml").read_text("utf-8"))
    rules = load_rules(DEFAULT_RULES_DIR)
    for group in ("staging_faers", "staging_reference", "matching"):
        for table, spec in contracts[group].items():
            expected = {c["name"] for c in spec["columns"] if c.get("nullable") is False}
            actual = {r.field for r in rules[table].rules if r.type == "not_null"}
            assert actual == expected, table
            known = {c["name"] for c in spec["columns"]}
            for rule in rules[table].rules:
                if rule.field:
                    assert rule.field in known, (rule.id, rule.field)


def test_match_status_rules_match_shared_enum():
    enums = yaml.safe_load((ROOT / "contracts" / "enums.yaml").read_text("utf-8"))
    rules = load_rules(DEFAULT_RULES_DIR)
    expected = set(enums["match_status"])

    for source in ("match_drug", "match_product_us", "match_product_eg"):
        status_rule = next(
            rule
            for rule in rules[source].rules
            if rule.field == "match_status" and rule.type == "set_in"
        )
        assert set(status_rule.params["values"]) == expected


@pytest.mark.parametrize(
    "text, fragment",
    [
        ("source: s\nrules:\n  - {id: a, field: x, type: nope, severity: error}\n", "type"),
        ("source: s\nrules:\n  - {id: a, field: x, type: not_null, severity: bad}\n", "severity"),
        ("source: s\nrules:\n  - {id: a, type: not_null, severity: error}\n", "field"),
        ("source: s\nrules:\n  - {id: a, field: x, type: regex, severity: error}\n", "pattern"),
        ("source: s\nrules:\n  - {id: a, field: x, type: range, severity: error}\n", "range"),
        (
            "source: s\nrules:\n  - {id: a, field: x, type: not_null, severity: error, typo: 1}\n",
            "unknown key",
        ),
        ("rules:\n  - {id: a, field: x, type: not_null, severity: error}\n", "source"),
    ],
)
def test_bad_rule_files_are_rejected(tmp_path, text, fragment):
    write_rules(tmp_path, "bad.yaml", text)
    with pytest.raises(ValueError, match=fragment):
        load_rules(tmp_path)


def test_duplicate_rule_ids_across_files_are_rejected(tmp_path):
    body = "source: {}\nrules:\n  - {{id: same, field: x, type: not_null, severity: error}}\n"
    write_rules(tmp_path, "a.yaml", body.format("one"))
    write_rules(tmp_path, "b.yaml", body.format("two"))
    with pytest.raises(ValueError, match="duplicate rule id"):
        load_rules(tmp_path)


def test_empty_rules_folder_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="no .yaml"):
        load_rules(tmp_path)
