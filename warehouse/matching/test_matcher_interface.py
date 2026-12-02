from common.interfaces import MatchStatus
from matching.engine import RxNormMatcher


def make_matcher():
    concepts = [
        {
            "RXCUI": "161",
            "SAB": "RXNORM",
            "TTY": "IN",
            "STR": "Acetaminophen",
            "SUPPRESS": "N",
        }
    ]
    return RxNormMatcher(concepts)


def test_exact_match_returns_status_and_evidence():
    result = make_matcher().match(
        {"primaryid": "100", "drugname": "Tylenol", "prod_ai": "Acetaminophen"}
    )

    assert result.original_record_id == "100"
    assert result.matched_drug_id == "161"
    assert result.match_status == MatchStatus.MATCHED
    assert result.reference_source == "RXNORM"
    assert result.matching_evidence


def test_fuzzy_match_needs_review():
    result = make_matcher().match(
        {"primaryid": "101", "drugname": None, "prod_ai": "Acetaminopheen"}
    )

    assert result.matched_drug_id == "161"
    assert result.match_status == MatchStatus.NEEDS_REVIEW


def test_unmatched_record_has_unmatched_status():
    result = make_matcher().match(
        {"primaryid": "102", "drugname": "Unknown", "prod_ai": None}
    )

    assert result.matched_drug_id is None
    assert result.match_status == MatchStatus.UNMATCHED


def test_match_batch_returns_one_result_per_record():
    records = [
        {"primaryid": "100", "drugname": "Tylenol", "prod_ai": "Acetaminophen"},
        {"primaryid": "102", "drugname": "Unknown", "prod_ai": None},
    ]

    assert len(make_matcher().match_batch(records)) == 2