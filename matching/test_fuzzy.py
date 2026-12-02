from matching.engine import RxNormMatcher


def test_fuzzy_fallback_matches_a_small_typo():
    concepts = [
        {
            "RXCUI": "161",
            "SAB": "RXNORM",
            "TTY": "IN",
            "STR": "Acetaminophen",
            "SUPPRESS": "N",
        }
    ]

    matcher = RxNormMatcher(concepts, enable_fuzzy=True)
    result = matcher.match_faers_pair(None, "Acetaminopheen")

    assert result.rxcui == "161"
    assert result.method == "fuzzy"
    assert result.score <= 0.85