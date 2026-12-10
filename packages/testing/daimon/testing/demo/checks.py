"""How the driver checks what a step gave back, a call's answer or a command's output, against
the script, and the error it raises when it does not hold."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Literal

from daimon.core.errors import DaimonError

__all__ = ["CallFailed", "checked", "counted"]


class CallFailed(DaimonError, AssertionError):
    """A step broke what the script says of it, or the script names a place or a person the
    demo does not have."""

    code: Literal["demo_call_failed"] = "demo_call_failed"


def checked(
    has: Sequence[str],
    lacks: Sequence[str],
    save: Mapping[str, str],
    where: str,
    text: str,
    saved: dict[str, str],
) -> None:
    """Raise ``CallFailed`` when ``text`` lacks words of ``has`` or holds words of ``lacks``;
    keep the first group of each ``save`` pattern in ``saved``."""
    for words in has:
        if words not in text:
            raise CallFailed(f"{where}: expected {words!r} in:\n{text}")
    for words in lacks:
        if words in text:
            raise CallFailed(f"{where}: {words!r} must not be in:\n{text}")
    for name, pattern in save.items():
        found = re.search(pattern, text)
        if found is None:
            raise CallFailed(f"{where}: nothing to save as {name!r} in:\n{text}")
        saved[name] = found[1]


def counted(times: Mapping[str, int], where: str, text: str) -> None:
    """Raise ``CallFailed`` unless ``text`` holds each text of ``times`` exactly that often."""
    for words, count in times.items():
        if (seen := text.count(words)) != count:
            raise CallFailed(f"{where}: {words!r} {seen} times, not {count}, in:\n{text}")
