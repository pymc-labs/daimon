"""Session-identity features: what a new session is built with, frozen in its snapshot.

A live session keeps the values it was created with (`SessionSnapshot.identity_features`),
so changing one never replaces it; `/new` or a replacement picks up the current values.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final

from daimon.core.features.registry import DYNAMIC, FEATURES
from daimon.core.features.snapshot import FeatureSnapshot

if TYPE_CHECKING:
    from daimon.core.session_snapshot import MaSkill

IDENTITY_KEYS: Final[tuple[str, ...]] = (
    "platform_prompt",
    "platform_skills",
    "agent_skills",
    "channel_skills",
    "memory_personal",
    "memory_shared",
    "memory_channel",
)
IDENTITY_RESOLVE_KEYS: Final[tuple[str, ...]] = (*IDENTITY_KEYS, "tool.read")
"""What to resolve for `SessionIdentity.of`: `channel_skills` depends on the read tool."""


@dataclass(frozen=True)
class SessionIdentity:
    """Values by key; a missing key is its default, so a session recorded before these
    features existed reads as everything on, as it ran. `loads_skills`: the session can
    reach the skill loader (`skill_loading`), so Dynamic leaves its custom skills to it;
    without it Dynamic attaches them as On. `dynamic_skills`: the capability skills
    (`WORKSPACE_SKILLS`, `GUIDE_SKILLS`) whose capability is Dynamic at the place.
    `carries_platform`: False for a Gemini or OpenAI conversation that goes without the
    platform's and capabilities' skills: one not on the agent's own template copy, or one
    made before they reached it (`recorded_identity`)."""

    values: Mapping[str, str] = field(default_factory=dict[str, str])
    loads_skills: bool = False
    dynamic_skills: frozenset[str] = frozenset()
    carries_platform: bool = True

    @classmethod
    def of(cls, features: FeatureSnapshot | None) -> SessionIdentity:
        """The current values at the place `features` was resolved."""
        if features is None:
            return DEFAULT_IDENTITY
        found = features.features
        return cls({key: found[key].value for key in IDENTITY_KEYS if key in found})

    @classmethod
    def frozen(cls, stored: Collection[tuple[str, str]]) -> SessionIdentity:
        """What a recorded session was created with, limited to features still registered."""
        return cls({key: value for key, value in stored if key in FEATURES})

    def on(self, key: str) -> bool:
        return self.values.get(key, FEATURES[key].default) != "off"

    def _loads(self, key: str) -> bool:
        return self.loads_skills and self.values.get(key) == DYNAMIC

    def stored(self) -> tuple[tuple[str, str], ...]:
        """Only values off their default, so an all-default snapshot keeps its JSON."""
        return tuple(sorted((k, v) for k, v in self.values.items() if v != FEATURES[k].default))

    def system(self, agent_system: str | None, platform: str | None) -> str | None:
        """The prompt sent in place of the agent's own (`system_for_platform`), if any."""
        from daimon.core.platform_system import system_for_platform

        return system_for_platform(agent_system, platform) if self.on("platform_prompt") else None

    def leaves(self, skill: MaSkill, key: str) -> bool:
        """Whether `skill`, which the skill feature `key` adds, goes to the loader instead of
        an attached slot: a custom skill whose feature, or capability, is Dynamic, whichever
        list (the agent's own, the platform's, the channel's) brings it."""
        capability = self.carries_platform and skill.skill_id in self.dynamic_skills
        loads = self._loads(key) or (self.loads_skills and capability)
        return loads and skill.type == "custom" and self.on(key)

    def _mode(self, skill: MaSkill, platform_skill_ids: Collection[str]) -> str:
        """ "on", "dynamic" (left to the loader) or "off" for one platform or channel skill."""
        platform = skill.skill_id in platform_skill_ids
        key = "platform_skills" if platform else "channel_skills"
        if not self.on(key) or (platform and not self.carries_platform):
            return "off"
        return DYNAMIC if self.leaves(skill, key) else "on"

    def extra_skills(
        self, channel_skills: Sequence[MaSkill], platform_skill_ids: Collection[str]
    ) -> tuple[MaSkill, ...]:
        """The turn's platform and channel skills these values attach."""
        return tuple(s for s in channel_skills if self._mode(s, platform_skill_ids) == "on")

    def loadable_skills(
        self,
        agent_skills: Sequence[MaSkill],
        channel_skills: Sequence[MaSkill],
        platform_skill_ids: Collection[str],
    ) -> tuple[MaSkill, ...]:
        """The custom skills these values leave to the loader instead of attaching: exactly
        what On would attach and `extra_skills` and `own_skills` leave out."""
        own = (s for s in agent_skills if self.leaves(s, "agent_skills"))
        extra = (s for s in channel_skills if self._mode(s, platform_skill_ids) == DYNAMIC)
        return tuple({s.skill_id: s for s in (*own, *extra)}.values())

    def own_skills(self, skills: Sequence[MaSkill]) -> list[MaSkill] | None:
        """The agent's own `skills` a session attaches, or None for all of them as they are."""
        if not self.on("agent_skills"):
            return []
        kept = [s for s in skills if not self.leaves(s, "agent_skills")]
        return None if len(kept) == len(skills) else kept

    def without_agent_skills(self) -> SessionIdentity:
        """The same session with none of its agent's own skills, attached or loadable."""
        return replace(self, values={**self.values, "agent_skills": "off"})

    @property
    def personal_memory(self) -> bool:
        """Only ever narrows a caller's own rule for mounting personal memory."""
        return self.on("memory_personal")

    @property
    def shared_memory(self) -> bool:
        return self.on("memory_shared")

    @property
    def channel_memory(self) -> bool:
        return self.on("memory_channel")


DEFAULT_IDENTITY: Final = SessionIdentity()
