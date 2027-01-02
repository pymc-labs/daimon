"""One turn's decision about reading work from a preceding provider session."""

from __future__ import annotations

from dataclasses import dataclass

from daimon.core.scope import AnswerSource
from daimon.core.session_compat import (
    CompatibilityDecision,
    ReplaceSession,
    ReuseAsIs,
    space_binding_changed,
)
from daimon.core.who_answers import Origin, may_carry, same_hold
from mux.contracts.resources import ProviderBinding
from mux.profiles import CONVERSATION_ONLY, INLINE_REUSE, PERSISTENT_WORKSPACE

_UNSTAMPED_HOSTS = frozenset(
    {INLINE_REUSE.profile_id, PERSISTENT_WORKSPACE.profile_id, CONVERSATION_ONLY.profile_id}
)


@dataclass(frozen=True)
class ContinuityDecision:
    """The final answer's source, retained through selection, replacement and adoption."""

    answer_source: AnswerSource
    room_answer: bool

    def permits(self, binding: ProviderBinding, source: Origin | None, now: Origin) -> bool:
        if not same_hold(source, now):
            return False
        if not self.room_answer:
            return not space_binding_changed(source.space if source else None, now.space)
        if binding.profile in _UNSTAMPED_HOSTS and (source is None or source.agent is None):
            return self.answer_source == "place" and not space_binding_changed(
                source.space if source else None, now.space
            )
        return may_carry(source, now)

    def changed_agent(self, source: Origin | None, now: Origin) -> bool:
        return bool(
            self.room_answer
            and source is not None
            and source.agent is not None
            and source.agent != now.agent
        )

    def select_replacement(
        self,
        base: CompatibilityDecision,
        binding: ProviderBinding,
        source: Origin | None,
        now: Origin,
    ) -> CompatibilityDecision:
        """Keep the host's compatibility reasons when continuity requires a fresh session."""
        held_alike = same_hold(source, now)
        if held_alike and (not self.room_answer or self.permits(binding, source, now)):
            return base
        reasons = () if isinstance(base, ReuseAsIs) else base.reasons
        if self.changed_agent(source, now) and "agent_identity" not in reasons:
            reasons = (*reasons, "agent_identity")
        if not held_alike and "credential_hold" not in reasons:
            reasons = (*reasons, "credential_hold")
        return ReplaceSession(reasons=reasons)
