from custom_components.voltahub.ws_client import is_valid_token, normalize_token


def test_normalize_token_strips_whitespace():
    assert normalize_token("  vh_br_abc123  ") == "vh_br_abc123"


def test_is_valid_token_accepts_correct_prefix():
    assert is_valid_token("vh_br_abc123") is True


def test_is_valid_token_rejects_wrong_prefix():
    assert is_valid_token("wrong_prefix_abc123") is False


def test_is_valid_token_rejects_empty_string():
    assert is_valid_token("") is False
