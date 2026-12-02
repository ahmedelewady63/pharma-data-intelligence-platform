from matching.ingredients import split_ingredients


def test_splits_backslash():
    assert split_ingredients(r"AMOXICILLIN\POTASSIUM CLAVULANATE") == [
        "AMOXICILLIN",
        "POTASSIUM CLAVULANATE",
    ]


def test_splits_plus_for_egyptian_products():
    assert split_ingredients("Amoxicillin + Clavulanate") == [
        "Amoxicillin",
        "Clavulanate",
    ]


def test_keeps_slash_inside_an_ingredient():
    name = "INFLUENZA A VIRUS A/CALIFORNIA/7/2009 (H1N1)"

    assert split_ingredients(name) == [name]


def test_keeps_and_inside_an_ingredient():
    assert split_ingredients(r"DOCUSATE SODIUM\SENNOSIDES A AND B") == [
        "DOCUSATE SODIUM",
        "SENNOSIDES A AND B",
    ]


def test_still_splits_slash_between_ingredients():
    assert split_ingredients("AMOXICILLIN/CLAVULANATE") == ["AMOXICILLIN", "CLAVULANATE"]


def test_still_splits_and_between_ingredient_words():
    assert split_ingredients("ACETAMINOPHEN AND CODEINE") == ["ACETAMINOPHEN", "CODEINE"]
