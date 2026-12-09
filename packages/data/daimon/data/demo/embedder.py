"""A made-up embedder for the demo and the tests: no model, no download, no network.

The same text always gives the same vector. Texts that are alike need not be near: the vector
is a hash of the whole text, spread over the width and scaled to length 1.
"""

from __future__ import annotations

import hashlib
import math
import struct
from collections.abc import Sequence

from daimon.data.embed import EMBEDDING_WIDTH

__all__ = ["WIDTH", "MadeUpEmbedder", "made_up_vector"]

WIDTH = EMBEDDING_WIDTH


def made_up_vector(text: str, width: int = WIDTH) -> list[float]:
    """The vector of ``text``: ``width`` numbers from its hash, of length 1."""
    raw = bytearray()
    block = 0
    while len(raw) < width * 4:
        raw += hashlib.sha256(f"{block}:{text}".encode()).digest()
        block += 1
    numbers = [n / 2**31 - 1.0 for (n,) in struct.iter_unpack(">I", bytes(raw[: width * 4]))]
    norm = math.sqrt(sum(x * x for x in numbers)) or 1.0
    return [x / norm for x in numbers]


class MadeUpEmbedder:
    """A ``daimon.data.embed.Embedder`` that hashes each text."""

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [made_up_vector(text) for text in texts]
