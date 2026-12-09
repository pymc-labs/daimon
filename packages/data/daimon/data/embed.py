"""What the store needs of an embedding model: texts in, one fixed-width vector per text out.

No model lives here, and no model's SDK: a deployment supplies an ``Embedder`` behind this
protocol (a real one's SDK stays in ``mux.drivers``). The demo and the tests use the made-up
one in ``daimon.data.demo.embedder``.
"""

from __future__ import annotations

import math
import struct
import sys
from array import array
from collections.abc import Sequence
from typing import Literal, Protocol

from daimon.core.errors import DaimonError

__all__ = ["EMBEDDING_WIDTH", "BadEmbedding", "Embedder", "checked_embedding"]

EMBEDDING_WIDTH = 384
"""How many numbers every stored embedding holds (the ``vector(384)`` column)."""

_SINGLE = struct.Struct("<f")
#: pgvector keeps each number in single precision and sums the squares in it for a cosine.
#: Half the largest single: the sum stays finite with room for its rounding.
_MOST_SQUARES = 2.0**127
#: The smallest normal single, once per number: at least one square is a normal single, so
#: the sum is never zero.
_LEAST_SQUARES = EMBEDDING_WIDTH * 2.0**-126


class Embedder(Protocol):
    """Turns texts into vectors that are near when the texts mean alike."""

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """One vector of ``EMBEDDING_WIDTH`` finite numbers per text, in the order given."""
        ...


class BadEmbedding(DaimonError, ValueError):
    """A vector the store cannot keep or search with: the wrong width, a number that is not
    finite, all zeros (whose distance to anything is undefined), or numbers too large or too
    small for pgvector's single precision to keep and compare."""

    code: Literal["bad_embedding"] = "bad_embedding"


def _single(x: float) -> float:
    """``x`` rounded to single precision, as pgvector keeps it."""
    try:
        packed = _SINGLE.pack(x)
    except OverflowError:
        raise BadEmbedding("an embedding holds only numbers single precision can hold") from None
    kept = array("f")
    kept.frombytes(packed)
    if sys.byteorder == "big":  # packed little-endian, read in the machine's order
        kept.byteswap()
    return kept[0]


def checked_embedding(numbers: Sequence[float]) -> tuple[float, ...]:
    """``numbers`` rounded to single precision, as pgvector keeps them, or ``BadEmbedding``.
    It checks the rounded numbers, so what it returns passes it again unchanged, and a vector
    the store cannot rank by is refused before it is written or searched with."""
    if len(numbers) != EMBEDDING_WIDTH:
        raise BadEmbedding(f"an embedding is {EMBEDDING_WIDTH} numbers wide, not {len(numbers)}")
    vector = tuple(float(x) for x in numbers)
    if not all(math.isfinite(x) for x in vector):
        raise BadEmbedding("an embedding holds only finite numbers")
    kept = tuple(_single(x) for x in vector)
    if not any(kept):
        raise BadEmbedding("an embedding of all zeros has no direction to compare")
    if not _LEAST_SQUARES <= sum(x * x for x in kept) <= _MOST_SQUARES:
        raise BadEmbedding(
            "an embedding's numbers are too large or too small for single precision to compare"
        )
    return kept
