from matching.pipeline import _ndc_digits, _product_key


def test_converts_4_4_2_ndc_to_11_digits():
    assert _ndc_digits("1234-5678-90") == "01234567890"


def test_converts_5_3_2_ndc_to_11_digits():
    assert _ndc_digits("12345-678-90") == "12345067890"


def test_converts_5_4_1_ndc_to_11_digits():
    assert _ndc_digits("12345-6789-0") == "12345678900"


def test_keeps_valid_11_digit_ndc():
    assert _ndc_digits("12345678901") == "12345678901"


def test_rejects_unclear_ndc():
    assert _ndc_digits("123-456-78") is None


def test_product_key_removes_separators():
    assert _product_key("01234-5678-90") == "01234567890"