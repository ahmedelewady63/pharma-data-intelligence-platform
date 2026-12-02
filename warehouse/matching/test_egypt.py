from matching.engine import RxNormMatcher


def make_matcher():
    concepts = [
        {
            "RXCUI": "19711",
            "SAB": "RXNORM",
            "TTY": "MIN",
            "STR": "amoxicillin / clavulanate",
            "SUPPRESS": "N",
        },
        {
            "RXCUI": "161",
            "SAB": "RXNORM",
            "TTY": "IN",
            "STR": "acetaminophen",
            "SUPPRESS": "N",
        },
    ]

    return RxNormMatcher(concepts, enable_fuzzy=False)


def test_matches_egyptian_combination_to_rxnorm_ingredient_set():
    result = make_matcher().match_egypt("Brand X", "Amoxicillin + Clavulanate")

    assert result.rxcui == "19711"
    assert result.method == "ingredient_set"


def test_matches_egyptian_single_ingredient():
    result = make_matcher().match_egypt("Brand Y", "Acetaminophen")

    assert result.rxcui == "161"
    assert result.method == "ingredient"