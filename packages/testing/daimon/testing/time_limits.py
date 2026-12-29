"""Opt-in test overrides for named production time limits.

Only limits listed here can be shortened. A test that does not request an override
sees the production value, including constants captured at import time.
"""

from __future__ import annotations

import sys
from types import ModuleType

import pytest

# Owner module and name. Keep this inventory narrow: these tests exercise the
# surrounding path, while a separate test can still assert the shipped value.
LIMITS = frozenset(
    {
        ("daimon.core.direct_messages", "_FENCE_CHECK_S"),
        ("daimon.adapters.discord.room_write_approval", "_EDIT_BUDGET_S"),
        ("daimon.adapters.mcp.door_write_transport", "_IO_SECONDS"),
    }
)

# Import-time copies of registered limits. A late import sees the patched owner.
ALIASES: dict[tuple[str, str], tuple[str, str]] = {}
# A function default binds at import. `exchange_guarded` is the currently
# registered capture; keep this table beside the inventory.
DEFAULTS = {
    ("daimon.adapters.mcp.door_write_transport", "exchange_guarded", "io_seconds"): (
        "daimon.adapters.mcp.door_write_transport",
        "_IO_SECONDS",
    ),
}


def shorten_time_limit(
    monkeypatch: pytest.MonkeyPatch, owner: ModuleType, name: str, seconds: float
) -> None:
    """Shorten one owner constant and its loaded import-time copies for this test."""
    key = (owner.__name__, name)
    if key not in LIMITS:
        raise ValueError(f"Unregistered time limit: {owner.__name__}.{name}")
    original = getattr(owner, name)
    if not isinstance(original, (int, float)) or isinstance(original, bool):
        raise TypeError(f"Expected a numeric time limit: {owner.__name__}.{name}")
    if not 0 < seconds < original:
        raise ValueError(f"Time limit must be shorter than {original}: {seconds}")
    monkeypatch.setattr(owner, name, seconds)
    for (module_name, alias_name), source in ALIASES.items():
        if source == key and (module := sys.modules.get(module_name)) is not None:
            monkeypatch.setattr(module, alias_name, seconds)
    for (module_name, function_name, parameter), source in DEFAULTS.items():
        if source != key or (module := sys.modules.get(module_name)) is None:
            continue
        function = getattr(module, function_name)
        defaults = dict(function.__kwdefaults__ or {})
        if parameter not in defaults or defaults[parameter] != original:
            raise AssertionError(f"Captured default changed: {module_name}.{function_name}")
        defaults[parameter] = seconds
        monkeypatch.setattr(function, "__kwdefaults__", defaults)
