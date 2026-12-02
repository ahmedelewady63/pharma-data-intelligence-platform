from common.interfaces import MatchStatus
from matching.engine import RxNormMatcher


def _concept(rxcui: str, tty: str, name: str) -> dict[str, str]:
    return {"RXCUI": rxcui, "SAB": "RXNORM", "TTY": tty, "STR": name, "SUPPRESS": "N"}


def test_normalized_product_match_keeps_the_same_strength():
    matcher = RxNormMatcher(
        [
            _concept("111", "IN", "PREDNISONE"),
            _concept("222", "SCD", "prednisone 1 MG Oral Tablet"),
            _concept("333", "SCD", "prednisone 20 MG Oral Tablet"),
        ],
        enable_fuzzy=False,
    )

    result = matcher.match_faers_pair("PREDNISONE 20 MG TABLET", None)

    assert result.rxcui == "333"


def test_equal_exact_ingredient_candidates_report_conflict():
    matcher = RxNormMatcher(
        [
            _concept("111", "IN", "ACETAMINOPHEN"),
            _concept("222", "IN", "ACETAMINOPHEN"),
        ],
        enable_fuzzy=False,
    )

    result = matcher.match({"primaryid": "1", "drugname": "ACETAMINOPHEN"})

    assert result.match_status is MatchStatus.CONFLICT


def test_conflict_is_a_status_not_a_match_method():
    from matching.pipeline import _choice_row

    matcher = RxNormMatcher(
        [
            _concept("111", "IN", "ACETAMINOPHEN"),
            _concept("222", "IN", "ACETAMINOPHEN"),
        ],
        enable_fuzzy=False,
    )
    choice = matcher.match_faers_pair("ACETAMINOPHEN", None)

    row = _choice_row(choice)

    assert row["match_method"] == "exact"
    assert row["match_status"] == "CONFLICT"
    assert row["RXCUI"] is None


def test_fuzzy_match_only_returns_ingredient_terms():
    matcher = RxNormMatcher(
        [
            _concept("111", "IN", "AMOXICILLIN"),
            _concept("222", "SCD", "AMOXICILLIN 500 MG Oral Capsule"),
        ],
        enable_fuzzy=True,
    )

    result = matcher.match_faers_pair("AMOXICILIN", None)

    assert result.rxcui == "111"
    assert result.tty == "IN"


def test_fuzzy_does_not_guess_an_egyptian_mixture():
    matcher = RxNormMatcher(
        [_concept("111", "IN", "AMOXICILLIN")],
        enable_fuzzy=True,
    )

    result = matcher.match_egypt("Combination product", "AMOXICILLIN + CLAVULANATE")

    assert result.rxcui is None
    assert result.method == "none"
