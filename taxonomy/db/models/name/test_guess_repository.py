import runpy
import sys
from unittest.mock import patch

import pytest

from . import guess_repository


@pytest.mark.parametrize(
    ("authors", "other_authors"), [([1, 2], [1, 3, 4, 5]), ([], [])]
)
def test_fallback_author_matches(authors: list[int], other_authors: list[int]) -> None:
    assert guess_repository.__file__ is not None
    with patch.dict(sys.modules, repoguess=None):
        fallback = runpy.run_path(
            guess_repository.__file__, run_name=guess_repository.__name__
        )
    query = fallback["NameData"](0, 10, 1900, authors, 20, 1)
    # Four matches at one collection outweigh two exact matches at another.
    train = [
        query._replace(collection=101, authors=other_authors, name_id=i)
        for i in range(2, 6)
    ]
    train.extend(query._replace(collection=102, name_id=i) for i in (6, 7))
    choice = fallback["get_top_choice"](query, train, fallback["DEFAULT_PARAMS"])
    assert choice == pytest.approx((101, 4 / 7))
