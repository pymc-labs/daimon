"""Settings an upgrade may still carry: removed features, fields and blocks start with a
warning.

The one list of what was removed. Anything else unknown still stops startup.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final, cast

import structlog

log = structlog.get_logger(__name__)

REMOVED_FEATURE_KEYS: Final[frozenset[str]] = frozenset(
    {
        "daimon_tools",
        "turn_controls",
        "checkpoint_prompt",
        "artifact_images",
        "status_log",
        "native_footer_cost",
        "unmentioned_reply_hint",
        "writers_none_notice",
        "waiting_card",
        "history_search",
        "builtin_integrations",
    }
)
"""Features dropped from the registry; `DAIMON_FEATURES__<KEY>` for one is ignored."""

REMOVED_FIELDS: Final[Mapping[str, frozenset[str]]] = {
    "tool_safety": frozenset({"allow_gate_overrides"}),
    "turn": frozenset({"status_log", "native_footer_cost"}),
    "discord": frozenset(
        {"writers_none_notice", "unmentioned_reply_hint", "tenant_cap_waiting_card"}
    ),
    "artifacts": frozenset({"embed_images"}),
    "selfhosted": frozenset({"admission_enabled", "harness_auth_bindings"}),
    "billing": frozenset({"selfhosted"}),
}
"""Fields dropped from a settings block, by block name.

Listed even for a block that would ignore extras, so each one is logged at boot instead of
vanishing without a trace.
"""


_REMOVED_HINTS: Final[Mapping[str, str]] = dict.fromkeys(
    (
        "DAIMON_SELFHOSTED__ADMISSION_ENABLED",
        "DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS",
        "DAIMON_BILLING__SELFHOSTED",
    ),
    "Run `daimon selfhosted init` for each team; prices come from the harness now.",
)

REMOVED_SERVER_FIELDS: Final[frozenset[str]] = frozenset(
    {"routine_claims", "wake_claims", "dm_routine_claims", "agent_chat_claims"}
)
"""Fields dropped from a `DAIMON_MCP_IDENTITY__SERVERS` entry: every signed server gets the
claims they switched on. Accepted in 0.4.0 only: delete them and this reader in 0.5.0, where
they are unknown fields again."""


REMOVED_BLOCKS: Final[frozenset[str]] = frozenset({"history_sync"})
"""Settings blocks dropped whole; every `DAIMON_<BLOCK>__*` variable of one is ignored.

Settings ignore an unknown block, and the environment source does not even pass one on, so
`without_removed_blocks` looks for its variables in the process environment as well.
"""


def without_removed_spec_features(features: Mapping[str, object]) -> dict[str, object]:
    """An agent spec's `features:` minus removed keys, each one logged."""
    kept: dict[str, object] = {}
    for key, raw in features.items():
        if key in REMOVED_FEATURE_KEYS:
            log.warning("settings.removed_variable_ignored", variable=f"features.{key}")
        else:
            kept[key] = raw
    return kept


def without_removed_features(features: Mapping[str, str]) -> dict[str, str]:
    """The deployment features minus removed keys, each one logged by its variable name."""
    kept: dict[str, str] = {}
    for key, raw in features.items():
        if key.lower() in REMOVED_FEATURE_KEYS:
            log.warning(
                "settings.removed_variable_ignored", variable=f"DAIMON_FEATURES__{key.upper()}"
            )
        else:
            kept[key] = raw
    return kept


def without_removed_fields(values: Mapping[str, object]) -> dict[str, object]:
    """Raw settings input minus removed block fields, each one logged by its variable."""
    cleaned = dict(values)
    for block, names in REMOVED_FIELDS.items():
        found = cleaned.get(block)
        if not isinstance(found, dict):
            continue
        fields = cast("dict[str, object]", found)
        for name in sorted(names.intersection(key.lower() for key in fields)):
            variable = f"DAIMON_{block}__{name}".upper()
            hint = {"hint": _REMOVED_HINTS[variable]} if variable in _REMOVED_HINTS else {}
            log.warning("settings.removed_variable_ignored", variable=variable, **hint)
        cleaned[block] = {key: v for key, v in fields.items() if key.lower() not in names}
    return cleaned


def without_removed_server_fields(servers: object) -> object:
    """A server list minus removed entry fields, logged once for the list by server name.

    Their values are never read: true and false behave the same. `agents` beside `connection` is
    logged and kept: `connections.move` reads it once, to share the server with who could ask
    those agents, and nothing decides by it after that. On a company data server (`door`) it is
    logged and kept too, as part of what an approval in flight was given for."""
    if not isinstance(servers, list):
        return servers
    kept: list[object] = []
    found: dict[str, list[str]] = {}
    shared: list[str] = []
    doors: list[str] = []
    for raw in cast("list[object]", servers):
        entry: object = raw
        if isinstance(raw, dict):
            fields = cast("dict[str, object]", raw)
            if "door" in fields:
                if fields.get("agents"):
                    doors.append(str(fields.get("name")))
                kept.append(entry)
                continue
            if fields.get("connection") and fields.get("agents"):
                shared.append(str(fields.get("name")))
            if names := sorted(REMOVED_SERVER_FIELDS.intersection(fields)):
                found[str(fields.get("name"))] = names
                entry = {key: v for key, v in fields.items() if key not in REMOVED_SERVER_FIELDS}
        kept.append(entry)
    if found:
        log.warning(
            "settings.removed_variable_ignored",
            variable="DAIMON_MCP_IDENTITY__SERVERS",
            fields=found,
            hint="These keys have no effect: every signed server gets these claims. "
            "Delete them; Daimon 0.5.0 refuses them.",
        )
    if shared:
        log.warning(
            "settings.removed_variable_ignored",
            variable="DAIMON_MCP_IDENTITY__SERVERS",
            fields=dict.fromkeys(shared, ["agents"]),
            hint="People reach a connection by its shares, not by these agents. Keep the list "
            "until `daimon connections move` has run.",
        )
    if doors:
        log.warning(
            "settings.removed_variable_ignored",
            variable="DAIMON_MCP_IDENTITY__SERVERS",
            fields=dict.fromkeys(doors, ["agents"]),
            hint="The list no longer counts. A person's Space, the agent's own setting and the "
            "room decide who can use a company data server. Delete it.",
        )
    return kept


def without_removed_blocks(
    values: Mapping[str, object], environ: Mapping[str, str]
) -> dict[str, object]:
    """Raw settings input minus removed blocks, each variable of one logged by its name: from
    `environ`, from a `.env` file (which passes it on flat, as `daimon_<block>__<field>`) and
    from a block passed in directly."""
    prefixes = tuple(f"DAIMON_{block.upper()}__" for block in REMOVED_BLOCKS)
    found = {name.upper() for name in (*environ, *values) if name.upper().startswith(prefixes)}
    for block in REMOVED_BLOCKS:
        passed = values.get(block)
        if isinstance(passed, dict):
            found |= {
                f"DAIMON_{block}__{name}".upper() for name in cast("dict[str, object]", passed)
            }
    for variable in sorted(found):
        log.warning("settings.removed_variable_ignored", variable=variable)
    return {
        key: value
        for key, value in values.items()
        if key not in REMOVED_BLOCKS and not key.upper().startswith(prefixes)
    }
