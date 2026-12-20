import pytest

from taxonomy import parsing


@pytest.mark.parametrize("label", ["CD13", "BMNH", "lost", "Smith collection"])
def test_collection_label(label: str) -> None:
    assert parsing.matches_grammar(label, parsing.collection_pattern)


@pytest.mark.parametrize("label", ["13", "13CD", "CD1A", "CD-13", "lost13"])
def test_invalid_collection_label(label: str) -> None:
    assert not parsing.matches_grammar(label, parsing.collection_pattern)
