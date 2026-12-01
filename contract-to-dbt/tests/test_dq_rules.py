"""Deterministic DQ-rule -> dbt test parsing. Valid-by-construction: it emits only well-formed tests
and routes anything it cannot map to an explicit `unmapped` list (surfaced, never a broken test).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

_M = Path(__file__).resolve().parent.parent / "emit-dbt-project" / "scripts" / "dq_rules.py"
_spec = importlib.util.spec_from_file_location("kf_dq", _M)
dq = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dq)

_ESTATE = {"Canvas", "Campaign"}


def test_not_null_and_unique():
    tests, unmapped = dq.parse_dq("F: Unique\nF: Not Null", "id", _ESTATE)
    assert "not_null" in tests and "unique" in tests
    assert unmapped == []


def test_expression_ge():
    tests, unmapped = dq.parse_dq("A: >= CreatedDateTime", "UpdatedDateTime", _ESTATE,
                                  {"UpdatedDateTime", "CreatedDateTime"})
    assert tests == [{"dbt_utils.expression_is_true": {"arguments": {
        "expression": ">= CreatedDateTime"}}}]
    assert unmapped == []


def test_expression_with_current_column_prefix_emits_operator_tail():
    tests, unmapped = dq.parse_dq("A: UpdatedDateTime >= CreatedDateTime", "UpdatedDateTime", _ESTATE,
                                  {"UpdatedDateTime", "CreatedDateTime"})
    assert tests == [{"dbt_utils.expression_is_true": {"arguments": {
        "expression": ">= CreatedDateTime"}}}]
    assert unmapped == []


def test_expression_with_quoted_current_column_preserves_right_identifier():
    tests, unmapped = dq.parse_dq(
        'A: `UpdatedDateTime` >= `CreatedDateTime`', "UpdatedDateTime", _ESTATE,
        {"UpdatedDateTime", "CreatedDateTime"})
    assert tests == [{"dbt_utils.expression_is_true": {"arguments": {
        "expression": ">= `CreatedDateTime`"}}}]
    assert unmapped == []


def test_expression_with_different_left_operand_is_unmapped():
    tests, unmapped = dq.parse_dq("A: CreatedDateTime <= UpdatedDateTime", "UpdatedDateTime", _ESTATE,
                                  {"UpdatedDateTime", "CreatedDateTime"})
    assert tests == []
    assert unmapped == ["CreatedDateTime <= UpdatedDateTime"]


def test_expression_does_not_strip_prefix_of_similar_identifier():
    tests, unmapped = dq.parse_dq(
        "A: UpdatedDateTimeUtc >= CreatedDateTime", "UpdatedDateTime", _ESTATE,
        {"UpdatedDateTime", "UpdatedDateTimeUtc", "CreatedDateTime"})
    assert tests == []
    assert unmapped == ["UpdatedDateTimeUtc >= CreatedDateTime"]


def test_expression_with_missing_contract_column_is_unmapped():
    tests, unmapped = dq.parse_dq("A: >= UpdatedDateTime", "FivetranSyncedDateTime", _ESTATE,
                                  {"FivetranSyncedDateTime"})
    assert tests == []
    assert unmapped == [">= UpdatedDateTime"]


def test_relationship_intra_estate():
    tests, unmapped = dq.parse_dq("F: Maps to Canvas.CanvasId", "CanvasId",
                                  {"Canvas": {"CanvasId"}}, {"CanvasId"})
    assert tests == [{"relationships": {"arguments": {
        "to": "ref('Canvas')", "field": "CanvasId"}}}]
    assert unmapped == []


def test_relationship_uses_emitted_model_name_case_insensitively():
    tests, unmapped = dq.parse_dq("F: Maps to Canvas_Step.CanvasStepId", "CanvasStepId",
                                  {"canvas_step": {"CanvasStepId"}}, {"CanvasStepId"})
    assert tests == [{"relationships": {"arguments": {
        "to": "ref('canvas_step')", "field": "CanvasStepId"}}}]
    assert unmapped == []


def test_relationship_with_missing_target_field_is_unmapped():
    tests, unmapped = dq.parse_dq("F: Maps to Campaign.id", "CampaignId",
                                  {"Campaign": {"CampaignId"}}, {"CampaignId"})
    assert tests == []
    assert unmapped == ["Maps to Campaign.id"]


def test_relationship_with_model_set_is_unmapped_without_field_evidence():
    tests, unmapped = dq.parse_dq("F: Maps to Campaign.id", "CampaignId",
                                  {"Campaign"}, {"CampaignId"})
    assert tests == []
    assert unmapped == ["Maps to Campaign.id"]


def test_relationship_with_ambiguous_normalised_alias_is_unmapped():
    tests, unmapped = dq.parse_dq("F: Maps to CANVAS_STEP.id", "CanvasStepId", {
        "Canvas_Step": {"id"}, "canvas_step": {"id"},
    }, {"CanvasStepId"})
    assert tests == []
    assert unmapped == ["Maps to CANVAS_STEP.id"]


def test_relationship_external_is_unmapped_not_a_test():
    tests, unmapped = dq.parse_dq("F: Maps to User.id", "UserId", {"Canvas": {"CanvasId"}}, {"UserId"})
    assert tests == []
    assert any("User.id" in u for u in unmapped)


def test_regex_is_unmapped():
    tests, unmapped = dq.parse_dq(r"F: Regex /^\S+@\S+\.\S+$/", "email", _ESTATE, {"email"})
    assert tests == []
    assert any("Regex" in u for u in unmapped)


def test_multiline_mixed_maps_and_notnull():
    tests, unmapped = dq.parse_dq(
        "A: Maps to Dim_Customer_Account.CustomerAccountSapId\nA: Not Null", "acct", _ESTATE,
        {"acct"})
    assert "not_null" in tests  # the notnull half is deterministic
    assert any("Dim_Customer_Account" in u for u in unmapped)  # external map surfaced
