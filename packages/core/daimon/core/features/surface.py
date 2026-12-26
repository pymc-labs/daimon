"""How the surfaces say a feature: its words, its controls and its schema.

Chat `/settings`, the web API and the CLI describe features from here, so a new registry
key reaches every surface with no surface code. Pure.

A control's choice is one string, ``key:tier:value`` with ``:lock`` after an admin's
Lock, and ``@<agent>`` after the agent tier's choice (the agent it applies to).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any, Final, cast

from daimon.core.config import Settings
from daimon.core.features.registry import (
    BACKEND_NAMES,
    DEFAULT,
    DYNAMIC,
    FEATURES,
    LOCKABLE,
    TIERS,
    Category,
    FeatureSpec,
    Tier,
)
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.service import (
    FeatureChange,
    FeatureView,
    TierSetting,
    where,
)
from daimon.core.features.snapshot import FeaturePlace, lacks_only_server_setup

CATEGORIES: Final[Mapping[Category, str]] = {
    "model_input": "What the agent sees",
    "chat": "Chat",
    "capabilities": "Capabilities",
    "web": "Web app pages",
    "limits": "Limits",
    "guardrails": "Safety",
}
_UNAVAILABLE: Final[Mapping[str, str]] = {
    "platform": "Not available here",
    "backend": "Not available for this agent's model provider",
    "requires": "Not set up",
}
_FALLBACK: Final[Mapping[str, str]] = {
    "backend": "runs as On, since this agent's model provider can't load skills on demand",
}
LOCK_FLAG: Final = "lock"
PAGE_MARK: Final = "~"
"""Splits a token from the pages its screen sat on: `~<list page>[~<agent picker page>]`."""


def present(views: Iterable[FeatureView]) -> tuple[FeatureView, ...]:
    """The views of features that exist in this workspace (`in_workspace`): every listing,
    the web's and the CLI's included, leaves out the rest, saved values or not."""
    return tuple(view for view in views if view.resolved.unavailable != "workspace")


def listed(
    views: Iterable[FeatureView], settings: Settings | None, place: FeaturePlace
) -> tuple[FeatureView, ...]:
    """The views a chat or agent listing shows: a feature that is not available here and has
    no saved value at any tier is left out, as the web does (`Settings.tsx`), so nobody is
    offered a row they cannot use. One lacking only setup the MCP server may carry stays: its
    Off still applies (`unseen_setup_allows`). The one place that rule lives; every listing
    calls it."""
    return tuple(
        view
        for view in present(views)
        if view.resolved.unavailable is None
        or any(t.value != DEFAULT for t in view.tiers)
        or lacks_only_server_setup(view.spec, settings, place)
    )


def agent_listed(
    views: Iterable[FeatureView], settings: Settings | None, place: FeaturePlace
) -> tuple[FeatureView, ...]:
    """`listed` for an agent: with `web_awareness` Off here it also leaves out that row and the
    web app's own (`web.*`), so the agent is not told the web app exists. `change_setting`
    still takes their keys."""
    views = tuple(views)
    web = next((view for view in views if view.spec.key == "web_awareness"), None)
    if web is not None and not web.resolved.on:
        views = tuple(v for v in views if v is not web and not v.spec.key.startswith("web."))
    return listed(views, settings, place)


def value_text(spec: FeatureSpec, value: str, locked: bool = False) -> str:
    text = spec.label(value)
    return f"{text}, locked" if locked and value != DEFAULT else text


def ask_to_turn_on(spec: FeatureSpec) -> str:
    """Who to ask to turn `spec` on: the last sentence of every refusal for a feature that
    is off. Only a server admin changes one that leaves out agent owners and delegated
    admins (long jobs, cloud computers); anything else an admin or an owner can."""
    if spec.authority.action is None and not spec.authority.agent_owner:
        return "Ask a server admin to turn it on."
    return "Ask an admin or an owner to turn it on."


def turned_off_text(tool: str, spec: FeatureSpec) -> str:
    """The refusal for `tool` while its feature `spec` is Off here; one wording for the
    server's gate and the turn's approval check."""
    return (
        f"{spec.name} is turned off here, so {tool} can't run. Nothing was done. "
        f"{ask_to_turn_on(spec)}"
    )


def unavailable_text(spec: FeatureSpec, reason: str) -> str:
    if reason == "depends_on":
        needs = ", ".join(FEATURES[key].name for key in spec.depends_on if key in FEATURES)
        return f"Needs {needs}" if needs else "Not available here"
    return _UNAVAILABLE.get(reason, "Not available here")


def source_text(spec: FeatureSpec, resolved: ResolvedFeature, platform: str | None) -> str:
    """What is in effect and where it comes from, as one phrase."""
    if resolved.unavailable is not None:
        return unavailable_text(spec, resolved.unavailable)
    if resolved.fallback is not None:
        text = source_text(spec, replace(resolved, value=DYNAMIC, fallback=None), platform)
        return f"{text}; {_FALLBACK[resolved.fallback]}"
    text = spec.label(resolved.value)
    if resolved.tier == "default":
        return f"{text}, the default"
    if resolved.tier == "deployment":
        return f"{text} everywhere" + (", locked" if resolved.locked else "")
    where_ = where(resolved.tier, platform)
    return f"{text}, locked by {where_}" if resolved.locked else f"{text}, set for {where_}"


def own_text(spec: FeatureSpec, own: TierSetting) -> str:
    return value_text(spec, own.value, own.locked)


def change_note(change: FeatureChange, platform: str | None) -> str:
    """What a change saved, and what is in effect when another tier still decides."""
    spec, after, resolved = change.view.spec, change.after, change.view.resolved
    where_ = where(change.tier, platform)
    if after.value == DEFAULT:
        note = f"{spec.name} is back to the default for {where_}."
    else:
        note = f"{spec.name} is now {value_text(spec, after.value, after.locked)} for {where_}."
    if resolved.tier != change.tier or resolved.fallback is not None:
        note += f" In effect: {source_text(spec, resolved, platform)}."
    return note


def with_pages(raw: str, page: int = 0, picker: int = 0) -> str:
    """`raw` followed by the pages it was pressed on, none when both are the first."""
    if picker:
        return f"{raw}{PAGE_MARK}{page}{PAGE_MARK}{picker}"
    return f"{raw}{PAGE_MARK}{page}" if page else raw


def split_pages(raw: str) -> tuple[str, list[int]] | None:
    """``(token, pages)`` with the pages as numbers, or None when a mark is malformed."""
    base, *marks = raw.split(PAGE_MARK)
    pages = [int(m) if m.isascii() and m.isdecimal() and len(m) <= 4 else None for m in marks]
    if len(pages) > 2 or None in pages:
        return None
    return base, [n or 0 for n in pages]


def choice(
    key: str,
    tier: Tier,
    value: str,
    *,
    locked: bool = False,
    agent: str | None = None,
    page: int = 0,
    picker: int = 0,
) -> str:
    raw = f"{key}:{tier}:{value}" + (f":{LOCK_FLAG}" if locked else "")
    return with_pages(f"{raw}@{agent}" if agent else raw, page, picker)


@dataclass(frozen=True)
class Choice:
    key: str
    tier: Tier
    value: str
    locked: bool = False
    agent: str | None = None
    page: int = 0
    """The list page the choice was pressed on, so the screen after it keeps that place."""
    picker: int = 0


def parse_choice(raw: object) -> Choice | None:
    """A pressed choice, or None when it names no registered key, tier or value."""
    if not isinstance(raw, str) or (split := split_pages(raw)) is None:
        return None
    raw, (page, picker) = split[0], (split[1] + [0, 0])[:2]
    body, _, agent = raw.partition("@")
    parts = body.split(":")
    if len(parts) not in (3, 4) or (agent == "" and "@" in raw):
        return None
    key, tier, value, *flag = parts
    spec = FEATURES.get(key)
    if spec is None or tier not in TIERS or tier == "deployment":
        return None
    if value != DEFAULT and value not in spec.values:
        return None
    if flag and flag != [LOCK_FLAG]:
        return None
    if agent and tier != "agent":
        return None
    return Choice(key, cast(Tier, tier), value, bool(flag), agent or None, page, picker)


def tier_options(
    spec: FeatureSpec,
    tier: Tier,
    own: TierSetting,
    *,
    can_lock: bool,
    agent: str | None = None,
    page: int = 0,
    picker: int = 0,
) -> tuple[tuple[str, str], ...]:
    """``(choice, label)`` for each other value this tier can take: the values, Default, and
    an admin's Lock of each. The agent's own built-in tool is never locked."""
    builtin = tier == "agent" and spec.key.startswith("tool.")
    options: list[tuple[str, str]] = []
    for value in (*spec.values, DEFAULT):
        if (TierSetting(tier, value)).text != own.text:
            options.append(
                (
                    choice(spec.key, tier, value, agent=agent, page=page, picker=picker),
                    spec.label(value),
                )
            )
    if can_lock and not builtin and tier in LOCKABLE and not spec.authority.native:
        options += [
            (
                choice(spec.key, tier, value, locked=True, agent=agent, page=page, picker=picker),
                value_text(spec, value, True),
            )
            for value in spec.values
            if TierSetting(tier, value, True).text != own.text
        ]
    return tuple(options)


def feature_schema() -> list[dict[str, Any]]:
    """Every registered feature, for a surface that draws its own controls from it."""
    return [
        {
            "key": spec.key,
            "name": spec.name,
            "category": spec.category,
            "categoryName": CATEGORIES[spec.category],
            "effect": spec.effect,
            "combine": spec.combine,
            "values": [{"value": v, "label": label} for v, label in spec.values.items()],
            "default": spec.default,
            "maxLength": spec.max_length,
            "tiers": list(spec.tiers),
            "lockable": [t for t in spec.tiers if t in LOCKABLE and not spec.authority.native],
            "backendTiers": {b: list(t) for b, t in spec.backend_tiers.items()},
            "backendFixed": dict(spec.backend_fixed),
            "backendNames": dict(BACKEND_NAMES),
            "platforms": sorted(spec.platforms),
            "requires": list(spec.requires),
            "dependsOn": list(spec.depends_on),
            "threadAnyone": spec.authority.thread_anyone,
            "native": spec.authority.native,
            "binds": spec.binds,
            "doc": spec.doc,
        }
        for spec in FEATURES.values()
    ]


def view_json(view: FeatureView, platform: str | None) -> dict[str, Any]:
    """One feature at a place for a surface that draws its own controls: each tier's own
    value (with its `expected` text), what is in effect, where from, why it cannot apply,
    and (`fallback`) why Dynamic runs as On."""
    resolved = view.resolved
    return {
        "key": view.spec.key,
        "name": view.spec.name,
        "tiers": [
            {"tier": t.tier, "value": t.value, "locked": t.locked, "text": t.text}
            for t in view.tiers
        ],
        "value": resolved.value,
        "source": resolved.tier,
        "locked": resolved.locked,
        "unavailable": resolved.unavailable,
        "summary": source_text(view.spec, resolved, platform),
        # Only when Dynamic runs as On, so every other feature's document is unchanged.
        **({"fallback": resolved.fallback} if resolved.fallback is not None else {}),
    }
