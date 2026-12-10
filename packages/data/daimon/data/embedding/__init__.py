"""Embeddings under a pinned specification: what a specification is and which embedders run
(`spec`)."""

from daimon.data.embedding.spec import (
    REGISTRY,
    SETTINGS,
    EmbeddingSpec,
    Registered,
    Setting,
    embedder_for,
)

__all__ = ["REGISTRY", "SETTINGS", "EmbeddingSpec", "Registered", "Setting", "embedder_for"]
