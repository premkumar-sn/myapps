import pytest
from src.comparator import SourceTargetComparator

def test_compare_dicts_exact_match(comparator):
    s = {"id": 1, "name": "Test", "val": 42}
    t = {"id": 1, "name": "Test", "val": 42}
    assert comparator.compare_dicts(s, t) == {}

def test_compare_dicts_blank_legacy_fields(comparator):
    # None and empty string should be treated as equivalent for optional legacy fields
    s = {"id": 1, "notes": None}
    t = {"id": 1, "notes": ""}
    assert comparator.compare_dicts(s, t) == {}

def test_compare_dicts_numerical_tolerance(comparator):
    s = {"id": 1, "score": 99.999999999}
    t = {"id": 1, "score": 100.0}
    assert comparator.compare_dicts(s, t) == {}

def test_compare_dicts_mismatch(comparator):
    s = {"id": 1, "name": "Source"}
    t = {"id": 1, "name": "Target"}
    diffs = comparator.compare_dicts(s, t)
    assert "name" in diffs
    assert diffs["name"]["source"] == "Source"
    assert diffs["name"]["target"] == "Target"

def test_compare_lists_with_key_field(comparator, sample_source_data, sample_target_data):
    result = comparator.compare_lists(sample_source_data, sample_target_data, key_field="id")
    
    # ID 1: notes None vs "" -> should match (no mismatch)
    # ID 2: value 200.5 vs 200.5000000001 -> within tolerance -> should match
    # ID 3: value 300.0 vs 305.0 -> mismatch
    assert len(result["mismatches"]) == 1
    assert result["mismatches"][0]["id"] == 3
    assert "value" in result["mismatches"][0]["differences"]
    assert len(result["source_only"]) == 0
    assert len(result["target_only"]) == 0

def test_compare_lists_positional(comparator):
    s = [{"a": 1}, {"b": 2}]
    t = [{"a": 1}, {"b": 3}]
    result = comparator.compare_lists(s, t)
    assert len(result["mismatches"]) == 1
    assert result["mismatches"][0]["index"] == 1
