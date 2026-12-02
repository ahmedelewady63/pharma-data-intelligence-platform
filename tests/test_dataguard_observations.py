import pytest

from dataguard.observations import (
    drugname_separator_rate,
    multi_ingredient_rate,
    ndc_coverage,
    normalize_ndc11,
    outcome_coverage,
    report_count_difference,
)


def test_report_count_difference_uses_distinct_primaryid():
    drug = [{"primaryid": "1"}, {"primaryid": "1"}, {"primaryid": "2"}, {"primaryid": "3"}]
    reac = [{"primaryid": "1"}, {"primaryid": "2"}]
    row = report_count_difference(drug, reac)[0]
    assert row["numerator"] == 1 and "only_in_drug=1" in row["note"]


def test_outcome_coverage():
    drug = [{"primaryid": "1"}, {"primaryid": "2"}, {"primaryid": "3"}, {"primaryid": "4"}]
    outc = [{"primaryid": "1"}, {"primaryid": "1"}, {"primaryid": "3"}, {"primaryid": "9"}]
    row = outcome_coverage(drug, outc)[0]
    assert (row["numerator"], row["denominator"], row["value"]) == (2, 4, 0.5)


def test_multi_ingredient_needs_an_explicit_separator():
    rows = [{"prod_ai": "A;B"}, {"prod_ai": "A"}, {"prod_ai": ""}, {"prod_ai": None}]
    out = multi_ingredient_rate(rows, ";")[0]
    assert (out["numerator"], out["denominator"]) == (1, 2)
    with pytest.raises(ValueError):
        multi_ingredient_rate(rows, "")


def test_drugname_separator_rate():
    rows = [{"drugname": "A/B"}, {"drugname": "C"}, {"drugname": None}]
    out = drugname_separator_rate(rows)[0]
    assert (out["numerator"], out["denominator"]) == (1, 2)


@pytest.mark.parametrize(
    "code, expected",
    [
        ("0093-0150-01", "00093015001"),
        ("12345-678-90", "12345067890"),
        ("12345-6789-1", "12345678901"),
        ("00093015001", "00093015001"),
        ("1234-56-78", None),
        ("abc", None),
        (None, None),
    ],
)
def test_normalize_ndc11(code, expected):
    assert normalize_ndc11(code) == expected


def test_ndc_coverage_against_rxnorm_and_packages():
    nadac = [{"ndc": "00093015001"}, {"ndc": "12345067890"}, {"ndc": "99999999999"}]
    atv = [{"ATV": "00093015001"}]
    pack = [{"ndcpackagecode": "12345-678-90"}, {"ndcpackagecode": "0093-0150-01"}]
    rx, pk = ndc_coverage(nadac, atv, pack)
    assert (rx["numerator"], rx["denominator"]) == (1, 3)
    assert (pk["numerator"], pk["denominator"]) == (2, 3)
