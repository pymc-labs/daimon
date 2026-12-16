"""Where the package's tests find the contract and its recorded examples: by path, in the Daimon
repository, so they need nothing installed but the package and the test tools."""

from __future__ import annotations

from pathlib import Path

FOLDER = Path(__file__).parents[2] / "testing" / "daimon" / "testing" / "door_fixtures"
"""The frozen contract (`CONTRACT.md`), its recorded examples and `SHA256SUMS`."""
CONTRACT = FOLDER / "CONTRACT.md"
