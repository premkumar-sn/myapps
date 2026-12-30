import pytest
from src.comparator import SourceTargetComparator

@pytest.fixture
def comparator():
    """Fixture providing a SourceTargetComparator instance."""
    return SourceTargetComparator()

@pytest.fixture
def sample_source_data():
    """Sample source dataset for testing."""
    return [
        {"id": 1, "name": "Alpha", "value": 100.0, "notes": None},
        {"id": 2, "name": "Beta", "value": 200.5, "notes": "active"},
        {"id": 3, "name": "Gamma", "value": 300.0, "notes": ""}
    ]

@pytest.fixture
def sample_target_data():
    """Sample target dataset matching/differing from source."""
    return [
        {"id": 1, "name": "Alpha", "value": 100.0, "notes": ""},
        {"id": 2, "name": "Beta", "value": 200.5000000001, "notes": "active"},
        {"id": 3, "name": "Gamma", "value": 305.0, "notes": None}
    ]
