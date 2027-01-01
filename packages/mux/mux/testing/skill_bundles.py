"""A synthetic skill too large to mount inline, for tests of the large-bundle paths."""

from __future__ import annotations

import random

LARGE_SKILL_NAME = "large-assets"


def large_skill_files() -> dict[str, bytes]:
    """SKILL.md and ten binary fonts, 4 MiB together; the same bytes on every call."""
    noise = random.Random(0)
    head = f"---\nname: {LARGE_SKILL_NAME}\ndescription: Fixture.\n---\nUse the fonts.\n"
    return {"SKILL.md": head.encode()} | {
        f"fonts/face-{index}.ttf": b"\xff" + noise.randbytes(420_000) for index in range(10)
    }
