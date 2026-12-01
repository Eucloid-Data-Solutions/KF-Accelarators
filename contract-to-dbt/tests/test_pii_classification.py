from scripts.pii_classification import classify_pii, normalize_dtype, normalize_govern_tag


def test_live_pii_tag_normalization_is_preserved():
    assert classify_pii("Level 2", "STRING") == {
        "state": "classified", "spec_value": "Level 2", "source_uc_tags": [],
        "governed_tags": {"pii_level": "level_2", "pii_dtype": "level_2_string"},
    }
    assert classify_pii("Level 1", "DECIMAL(10,2)", "email") == {
        "state": "classified", "spec_value": "Level 1", "source_uc_tags": ["email"],
        "governed_tags": {"pii_level": "level_1", "pii_dtype": "level_2_email"},
    }
    assert normalize_dtype("int") == "bigint"
    assert normalize_govern_tag("mobile") == "level_2_fax_phone"


def test_limited_is_non_blocking_indirect_pii_without_tags():
    assert classify_pii("LIMITED", "STRING") == {
        "state": "indirect", "spec_value": "LIMITED", "source_uc_tags": [],
        "governed_tags": {},
    }


def test_legacy_true_needs_review_while_false_is_non_personal():
    assert classify_pii("TRUE", "STRING")["state"] == "needs_review"
    assert classify_pii("FALSE", "STRING")["state"] == "non_personal"
