import pytest

from common.interfaces import DataGuard, MockDataGuard, QualityStatus
from dataguard.engine import NO_RULES_ID, RuleDataGuard
from dataguard.rules import DEFAULT_RULES_DIR, load_rules
from dataguard.scoring import decide_status, record_score, table_score

PHARMACY_RULE = "stg_nadac.pharmacy_type_indicator.set_in"


def nadac_row(**changes):
    row = {
        "ndc": "00093015001",
        "ndc_description": "DRUG A",
        "nadac_per_unit": "0.5",
        "effective_date": "2024-01-03",
        "as_of_date": "2024-01-10",
        "pricing_unit": "EA",
        "otc": "N",
        "pharmacy_type_indicator": "C/I",
        "classification_for_rate_setting": "G",
    }
    row.update(changes)
    return row


@pytest.mark.parametrize("guard", [MockDataGuard(), RuleDataGuard(drugname_policy="reject")])
def test_same_interface_cases_as_mock_guard(guard):
    typed: DataGuard = guard
    bad = typed.validate({"primaryid": "1", "drug_seq": 1, "drugname": ""}, "FAERS")
    ok = typed.validate({"primaryid": "1", "drug_seq": 1, "drugname": "X"}, "FAERS")
    assert bad.status is QualityStatus.REJECTED and bad.issues
    assert ok.status is QualityStatus.ACCEPTED and not ok.issues
    assert bad.record_id == ok.record_id == "1"
    assert 0.0 <= bad.quality_score <= 100.0


def test_batch_equals_single_for_record_rules():
    guard = RuleDataGuard(drugname_policy="reject")
    events = [
        {"primaryid": "1", "drug_seq": 1, "drugname": "A"},
        {"primaryid": "2", "drug_seq": 1, "drugname": ""},
        {"primaryid": "3", "drug_seq": 1, "drugname": "C", "sex": "X"},
    ]
    one_by_one = [guard.validate(e, "faers") for e in events]
    assert guard.validate_batch(events, "faers") == one_by_one
    assert [r.status for r in one_by_one] == [
        QualityStatus.ACCEPTED,
        QualityStatus.REJECTED,
        QualityStatus.NEEDS_REVIEW,
    ]


def test_warning_only_gives_needs_review_and_error_gives_rejected():
    guard = RuleDataGuard()
    warn = guard.validate(nadac_row(pharmacy_type_indicator="Z"), "stg_nadac")
    assert warn.status is QualityStatus.NEEDS_REVIEW
    assert [i.severity for i in warn.issues] == ["warning"]
    assert warn.quality_score == 95.0
    bad = guard.validate(nadac_row(nadac_per_unit="0", pricing_unit="KG"), "stg_nadac")
    assert bad.status is QualityStatus.REJECTED
    assert {i.rule_id for i in bad.issues} == {
        "stg_nadac.nadac_per_unit.positive",
        "stg_nadac.pricing_unit.set_in",
    }
    assert bad.quality_score == 50.0


def test_each_nadac_seed_check_fires():
    guard = RuleDataGuard()
    cases = {
        "stg_nadac.ndc.digits11": nadac_row(ndc="9301500"),
        "stg_nadac.ndc.not_null": nadac_row(ndc=""),
        "stg_nadac.nadac_per_unit.positive": nadac_row(nadac_per_unit="-1"),
        "stg_nadac.pricing_unit.set_in": nadac_row(pricing_unit="XX"),
        "stg_nadac.otc.set_in": nadac_row(otc="maybe"),
    }
    for rule_id, row in cases.items():
        ids = {i.rule_id for i in guard.validate(row, "stg_nadac").issues}
        assert rule_id in ids, rule_id
    assert guard.validate(nadac_row(), "stg_nadac").status is QualityStatus.ACCEPTED


def test_non_numeric_and_missing_values_in_range_rules():
    guard = RuleDataGuard()
    bad = guard.validate(nadac_row(nadac_per_unit="abc"), "stg_nadac")
    assert any("not a number" in i.message for i in bad.issues)
    nan = guard.validate(nadac_row(nadac_per_unit="nan"), "stg_nadac")
    assert nan.status is QualityStatus.REJECTED
    # a missing optional value is not checked by regex/range/set_in rules
    ok = guard.validate(nadac_row(pharmacy_type_indicator=""), "stg_nadac")
    assert ok.status is QualityStatus.ACCEPTED


def test_unique_rule_flags_later_copies_and_keeps_first():
    guard = RuleDataGuard()
    rows = [
        nadac_row(),
        nadac_row(),
        nadac_row(effective_date="2024-02-01", as_of_date="2024-02-08"),
    ]
    results = guard.validate_batch(rows, "stg_nadac")
    assert [r.status for r in results] == [
        QualityStatus.ACCEPTED,
        QualityStatus.REJECTED,
        QualityStatus.ACCEPTED,
    ]
    assert results[1].issues[0].rule_id == "stg_nadac.primary_key.unique"
    assert results[0].record_id == "00093015001|2024-01-03"


def test_single_record_skips_table_rules_and_reports_it():
    guard = RuleDataGuard()
    report = guard._run([nadac_row()], "stg_nadac", table_rules=False)
    assert "stg_nadac.primary_key.unique" in report.skipped_rules


def test_referential_rule_needs_reference_data():
    guard = RuleDataGuard()
    drugs = [
        {"primaryid": "1", "drug_seq": "1", "role_cod": "PS"},
        {"primaryid": "9", "drug_seq": "1", "role_cod": "PS"},
    ]
    without = guard.validate_table(drugs, "stg_faers_drug")
    assert "stg_faers_drug.primaryid.in_demo" in without.skipped_rules
    assert all(r.status is QualityStatus.ACCEPTED for r in without.results)
    refs = {"stg_faers_demo.primaryid": ["1", 2]}
    with_refs = guard.validate_table(drugs, "stg_faers_drug", references=refs)
    assert "stg_faers_drug.primaryid.in_demo" not in with_refs.skipped_rules
    assert [r.status for r in with_refs.results] == [
        QualityStatus.ACCEPTED,
        QualityStatus.REJECTED,
    ]


def test_abnormal_counts_are_flagged_not_rejected(tmp_path):
    (tmp_path / "t.yaml").write_text(
        "source: t\nrules:\n"
        "  - {id: t.group, type: max_group_size, severity: warning, key: pid, max: 2}\n",
        encoding="utf-8",
    )
    guard = RuleDataGuard(tmp_path)
    rows = [{"pid": "a"}] * 3 + [{"pid": "b"}]
    results = guard.validate_batch(rows, "t")
    assert [r.status for r in results] == [QualityStatus.NEEDS_REVIEW] * 3 + [
        QualityStatus.ACCEPTED
    ]


def test_unknown_source_is_not_silently_accepted():
    result = RuleDataGuard().validate({"primaryid": "1"}, "no_such_source")
    assert result.status is QualityStatus.NEEDS_REVIEW
    assert result.issues[0].rule_id == NO_RULES_ID


def test_source_name_is_case_insensitive():
    assert "faers" in load_rules()
    assert RuleDataGuard().validate({"primaryid": "1", "drug_seq": 1, "drugname": "X"}, "FAERS")


def test_score_helpers():
    assert decide_status([]) is QualityStatus.ACCEPTED
    assert record_score([]) == 100.0
    from common.interfaces import Issue

    many = [Issue("r", "f", "m", "error")] * 5
    assert record_score(many) == 0.0
    assert table_score({}) is None
    assert table_score({"completeness": (10, 0)}) == 100.0
    # completeness 100% (weight 30) and validity 50% (weight 30) -> 75
    assert table_score({"completeness": (10, 0), "validity": (10, 5)}) == 75.0


def test_table_score_and_rule_stats():
    guard = RuleDataGuard()
    rows = [nadac_row(), nadac_row(ndc="bad", effective_date="2024-02-01")]
    report = guard.validate_table(rows, "stg_nadac")
    stat = report.rule_stats["stg_nadac.ndc.digits11"]
    assert (stat.checked, stat.failed, stat.pass_rate) == (2, 1, 0.5)
    assert report.score is not None and 0 < report.score < 100
    assert report.status_counts == {"ACCEPTED": 1, "NEEDS_REVIEW": 0, "REJECTED": 1}


def test_group_size_rule_uses_profiled_warning_limit():
    guard = RuleDataGuard()
    rows = [{"primaryid": "1", "drug_seq": n} for n in range(101)]
    report = guard.validate_table(rows, "stg_faers_drug")
    rule_id = "stg_faers_drug.primaryid.group_size"
    assert rule_id not in report.skipped_rules
    assert report.rule_stats[rule_id].failed == 101
    assert all(r.status is QualityStatus.NEEDS_REVIEW for r in report.results)


def test_group_size_threshold_override_runs_the_rule():
    rule_id = "stg_faers_drug.primaryid.group_size"
    guard = RuleDataGuard(thresholds={rule_id: 2})
    rows = [{"primaryid": "1", "drug_seq": n} for n in (1, 2, 3)]
    report = guard.validate_table(rows, "stg_faers_drug")
    assert rule_id not in report.skipped_rules
    assert report.rule_stats[rule_id].failed == 3
    assert all(r.status is not QualityStatus.ACCEPTED for r in report.results)


def test_threshold_for_unknown_rule_is_an_error():
    with pytest.raises(ValueError, match="unknown rule"):
        RuleDataGuard(thresholds={"nope.rule": 5})


@pytest.mark.parametrize(
    "changes, rule_fragment",
    [
        ({"effective_date": "2024-01-11"}, "not_after_as_of_date"),
        ({"effective_date": "2024-13-45"}, "effective_date.date"),
        ({"as_of_date": "not a date"}, "as_of_date.date"),
    ],
)
def test_nadac_date_rules(changes, rule_fragment):
    result = RuleDataGuard().validate(nadac_row(**changes), "stg_nadac")
    assert result.status is QualityStatus.REJECTED
    assert any(rule_fragment in i.rule_id for i in result.issues)


def test_nadac_dates_accept_source_format_and_equal_dates():
    guard = RuleDataGuard()
    slash = nadac_row(effective_date="1/3/2024", as_of_date="1/10/2024")
    assert guard.validate(slash, "stg_nadac").status is QualityStatus.ACCEPTED
    same = guard.validate(nadac_row(effective_date="2024-01-10"), "stg_nadac")
    assert same.status is QualityStatus.ACCEPTED


def test_faers_drugname_rules_are_proposed_and_marked_not_from_the_contract():
    rules = {r.id: r for r in load_rules()["faers"].rules}
    for rule_id in ("faers.drugname.not_null_interface_test", "faers.drugname.not_null_review"):
        assert rules[rule_id].status == "proposed"
    text = (DEFAULT_RULES_DIR / "faers.yaml").read_text("utf-8")
    assert "NOT contract-derived" in text


def test_nadac_enum_warnings_are_active_for_real_values():
    report = RuleDataGuard().validate_table([nadac_row(pharmacy_type_indicator="Z")], "stg_nadac")
    assert report.results[0].status is QualityStatus.NEEDS_REVIEW
    assert PHARMACY_RULE not in report.proposed_off
    assert PHARMACY_RULE in report.rule_stats
    assert RuleDataGuard().validate(
        nadac_row(pharmacy_type_indicator="C/I"), "stg_nadac"
    ).status is QualityStatus.ACCEPTED


def test_enable_proposed_rejects_unknown_or_active_rule_ids():
    with pytest.raises(ValueError, match="not a proposed rule"):
        RuleDataGuard(enable_proposed=["stg_nadac.ndc.digits11"])
    with pytest.raises(ValueError, match="not a proposed rule"):
        RuleDataGuard(enable_proposed=["no.such.rule"])


def test_no_unsourced_price_rule_is_loaded():
    ids = {r.id for s in load_rules().values() for r in s.rules}
    assert "stg_eg_product.price_egp.range" not in ids


EMPTY_DRUGNAME = {"primaryid": "1", "drug_seq": 1, "drugname": ""}


@pytest.mark.parametrize(
    "policy, status, issues",
    [
        ("accept", QualityStatus.ACCEPTED, 0),
        ("review", QualityStatus.NEEDS_REVIEW, 1),
        ("reject", QualityStatus.REJECTED, 1),
    ],
)
def test_drugname_policy(policy, status, issues):
    result = RuleDataGuard(drugname_policy=policy).validate(EMPTY_DRUGNAME, "FAERS")
    assert result.status is status and len(result.issues) == issues


def test_default_accepts_contract_valid_empty_drugname():
    # contracts.yaml and event_schema.json: drugname is nullable
    for record in (EMPTY_DRUGNAME, {"primaryid": "1", "drug_seq": 1}):
        assert RuleDataGuard().validate(record, "FAERS").status is QualityStatus.ACCEPTED


def test_bad_drugname_policy_is_an_error():
    with pytest.raises(ValueError, match="drugname_policy"):
        RuleDataGuard(drugname_policy="maybe")
