"""What the store needs of an embedding model: texts in, one fixed-width vector per text out.

No model lives here, and no model's SDK: a deployment supplies an ``Embedder`` behind this
protocol (a real one's SDK stays in ``mux.drivers``). The demo and the tests use the made-up
one in ``daimon.data.demo.embedder``.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Literal, Protocol

from daimon.core.errors import DaimonError

__all__ = ["EMBEDDING_WIDTH", "BadEmbedding", "Embedder", "checked_embedding"]

EMBEDDING_WIDTH = 384
"""How many numbers every stored embedding holds (the ``vector(384)`` column)."""


class Embedder(Protocol):
    """Turns texts into vectors that are near when the texts mean alike."""

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """One vector of ``EMBEDDING_WIDTH`` finite numbers per text, in the order given."""
        ...


class BadEmbedding(DaimonError, ValueError):
    """A vector the store cannot keep or search with: the wrong width, a number that is not
    finite, or all zeros (whose distance to anything is undefined)."""

    code: Literal["bad_embedding"] = "bad_embedding"


def checked_embedding(numbers: Sequence[float]) -> tuple[float, ...]:
    """``numbers`` as the store keeps them, or ``BadEmbedding``."""
    if len(numbers) != EMBEDDING_WIDTH:
        raise BadEmbedding(f"an embedding is {EMBEDDING_WIDTH} numbers wide, not {len(numbers)}")
    vector = tuple(float(x) for x in numbers)
    if not all(math.isfinite(x) for x in vector):
        raise BadEmbedding("an embedding holds only finite numbers")
    if not any(vector):
        raise BadEmbedding("an embedding of all zeros has no direction to compare")
    return vector
