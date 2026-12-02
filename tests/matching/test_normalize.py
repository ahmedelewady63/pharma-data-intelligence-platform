"""Basic tests for the first Member 2 task: normalize drug names."""

from matching.normalize import (
    extract_form_route_hints,
    extract_strength,
    is_noninformative,
    normalize_name,
    split_parenthetical,
    strip_dose,
)


def test_normalize_sample_faers_drug_name():
    name = "TYLENOL EXTRA STRENGTH 500 MG"

    assert normalize_name(name) == "TYLENOL EXTRA STRENGTH"
    assert name == "TYLENOL EXTRA STRENGTH 500 MG"


def test_normalize_removes_case_spaces_punctuation_and_form_route():
    assert normalize_name("  Acetaminophen 500 mg, oral tablets! ") == "ACETAMINOPHEN"


def test_strip_dose_keeps_form_and_route_words():
    assert strip_dose("Amoxicillin 500 mg/5 ml oral suspension") == "AMOXICILLIN ORAL SUSPENSION"


def test_extracts_strength_and_concentration():
    assert extract_strength("Amoxicillin 500 mg/5 ml") == [("500", "MG/5ML")]


def test_extracts_form_and_route_hints():
    assert extract_form_route_hints("Acetaminophen 325 mg PO tab") == {
        "dosage_form": "TABLET",
        "route": "ORAL",
    }


def test_split_parenthetical_brand_and_ingredient():
    assert split_parenthetical("Tylenol (Acetaminophen) 500 mg") == (
        "TYLENOL",
        "ACETAMINOPHEN",
    )


def test_empty_and_placeholder_names_are_noninformative():
    assert normalize_name(None) == ""
    assert is_noninformative(None)
    assert is_noninformative("NOT REPORTED")
    assert is_noninformative("VACCINE LOT ABC123")
    assert not is_noninformative("TYLENOL")
