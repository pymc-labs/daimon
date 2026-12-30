"""One comparison key for configured agent names."""

import unicodedata


def normalize_agent_name(name: str) -> str:
    """Use the same Unicode and case key for routing, steering, and renames."""
    return unicodedata.normalize("NFKC", name).casefold()
