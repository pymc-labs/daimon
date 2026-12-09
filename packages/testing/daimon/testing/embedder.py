"""The made-up embedder for tests: no model, no download, no network. It lives in the data
package, since the demo uses it too."""

from __future__ import annotations

from daimon.data.demo.embedder import WIDTH, MadeUpEmbedder, made_up_vector

__all__ = ["WIDTH", "MadeUpEmbedder", "made_up_vector"]
