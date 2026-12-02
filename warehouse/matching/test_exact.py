from matching.candidates import generate_exact_candidates
from matching.index import RxNormIndex


def make_index():
    rows = [
        {
            "RXCUI": "161",
            "SAB": "RXNORM",
            "TTY": "IN",
            "STR": "Acetaminophen",
            "SUPPRESS": "N",
        }
    ]
    return RxNormIndex(rows)


def test_finds_exact_rxnorm_name():
    results = generate_exact_candidates("acetaminophen", make_index())

    assert len(results) == 1
    assert results[0].rxcui == "161"
    assert results[0].match_method == "exact"


def test_returns_empty_when_name_is_not_found():
    results = generate_exact_candidates("unknown medicine", make_index())

    assert results == []


def test_exact_match_keeps_strength_detail():
    results = generate_exact_candidates("acetaminophen 500 MG", make_index())

    assert results == []


def test_exact_ingredient_match_has_expected_score():
    results = generate_exact_candidates("acetaminophen", make_index())

    assert results[0].score == 0.95
