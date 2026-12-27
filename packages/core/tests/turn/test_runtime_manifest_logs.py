"""How loudly a skipped source representation is logged."""

from __future__ import annotations

from typing import Any

from daimon.core.turn.runtime_manifest import _skip_log  # pyright: ignore[reportPrivateUsage]
from mux.profiles.selfhosted import LOOP
from structlog.testing import capture_logs


class _Revision:
    def __init__(self, profile: str) -> None:
        self.profile = profile


def _level(revision: Any, reason: str | None) -> str:
    with capture_logs() as logged:
        _skip_log(revision, reason)("skipped")
    return logged[0]["log_level"]


def test_a_self_hosted_agent_with_no_daimon_toolset_is_not_a_warning() -> None:
    reason = "unrepresented connection tools"
    assert _level(_Revision(LOOP.profile_id), reason) == "debug"
    assert _level(_Revision(LOOP.profile_id), "unrepresentable connector name") == "warning"
    assert _level(_Revision("openai.hosted"), reason) == "warning"
    assert _level(None, reason) == "warning"
