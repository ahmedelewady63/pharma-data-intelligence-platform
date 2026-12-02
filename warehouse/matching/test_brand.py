from matching.candidates import generate_brand_candidates
from matching.index import RxNormIndex


def make_index(brand_first=True):
    concepts = [
        {"RXCUI": "123", "SAB": "RXNORM", "TTY": "BN",
         "STR": "Tylenol", "SUPPRESS": "N"},
        {"RXCUI": "456", "SAB": "RXNORM", "TTY": "IN",
         "STR": "Acetaminophen", "SUPPRESS": "N"},
    ]

    if brand_first:
        left, right = "123", "456"
    else:
        left, right = "456", "123"

    relations = [
        {"RXCUI1": left, "REL": "RO", "RXCUI2": right,
         "RELA": "has_tradename", "SAB": "RXNORM"}
    ]

    return RxNormIndex(concepts, relations)


def test_brand_matches_its_ingredient():
    results = generate_brand_candidates("TYLENOL", make_index())

    assert len(results) == 1
    assert results[0].rxcui == "456"
    assert results[0].match_method == "brand_to_ingredient"
    assert results[0].score == 0.90


def test_brand_match_works_when_relation_direction_is_reversed():
    results = generate_brand_candidates("Tylenol", make_index(brand_first=False))

    assert len(results) == 1
    assert results[0].rxcui == "456"


def test_unknown_brand_has_no_ingredient_match():
    results = generate_brand_candidates("Unknown brand", make_index())

    assert results == []