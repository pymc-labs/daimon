"""What the store keeps of an embedding, checked without a database.

pgvector keeps each number, and sums the squares for a cosine, in single precision:
``checked_embedding`` refuses a vector it could not keep or compare, and gives the rest as
pgvector keeps them. The writes of embeddings and the search by meaning each send one refused
vector through, to show where a refusal goes (``test_search.py``).
"""

from __future__ import annotations

import math
from collections.abc import Sequence

import pytest
from daimon.data.embed import BadEmbedding, checked_embedding
from daimon.testing.embedder import WIDTH


def some(number: float, many: int = WIDTH) -> list[float]:
    """``many`` of ``number``, then zeros."""
    return [number] * many + [0.0] * (WIDTH - many)


#: Vectors the store cannot keep or compare. The last two are within bounds as written and
#: outside them as pgvector keeps them.
CANNOT_KEEP = [
    pytest.param([1.0, 0.0], id="too_narrow"),
    pytest.param(some(math.nan), id="not_a_number"),
    pytest.param(some(math.inf), id="infinite"),
    pytest.param(some(0.0), id="all_zeros"),
    pytest.param(some(1e100), id="beyond_single_precision"),
    pytest.param(some(1e-100), id="rounds_to_zeros"),
    pytest.param(some(1e30), id="length_overflows"),
    pytest.param(some(1e-30), id="length_underflows"),
    pytest.param(some(1.5023145987371594e-18, 2), id="rounds_below_the_least"),
    pytest.param(some(7.530851732716321e18, 3), id="rounds_above_the_most"),
]


@pytest.mark.parametrize("vector", CANNOT_KEEP)
def test_a_vector_the_store_cannot_keep_or_compare_is_refused(vector: Sequence[float]) -> None:
    with pytest.raises(BadEmbedding):
        checked_embedding(vector)


def test_a_kept_embedding_passes_its_check_again() -> None:
    """``checked_embedding`` gives the numbers as pgvector keeps them, and those always pass
    it again: at and around each bound on the sum of squares (the smallest normal single once
    per number, and half the largest single), a vector is refused or kept unchanged."""
    for bound in (WIDTH * 2.0**-126, 2.0**127):
        for many in (1, 2, 3, WIDTH):
            for nudge in (-(2.0**-20), -(2.0**-40), 0.0, 2.0**-40, 2.0**-20):
                vector = [math.sqrt(bound / many) * (1 + nudge)] * many + [0.0] * (WIDTH - many)
                try:
                    kept = checked_embedding(vector)
                except BadEmbedding:
                    continue
                assert checked_embedding(kept) == kept, (bound, many, nudge)
