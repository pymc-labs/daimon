"""The sources rule for a turn with web search on, the same on every provider.

Built-in search takes no custom description on Claude, OpenAI or Gemini, so the
rule rides in a short block in front of this turn's user message, like
`progress_plans`. The system prompt and tools stay the same, so a prompt cache
survives a mid-thread toggle. A turn without search gets no block, except a self-hosted
reply whose agent wants search and does not get it: its block says why (`search_off_block`).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Final, Literal, cast

from daimon.core.features.model_input import SessionToolset, builtin_enabled
from mux.contracts.resources import AgentSpec

GUIDANCE = "After you use web search, end your reply with the sources you used, as links."

SearchOff = Literal["model", "unattended"]

#: Why a self-hosted reply whose agent wants search has none, in words the agent may repeat.
#: A model that lists search without a price is `model`: its searches could not be billed.
OFF_REASONS: Final[dict[SearchOff, str]] = {
    "model": "the chosen model does not offer it here; an admin can pick one that does",
    "unattended": (
        "nobody is waiting on this reply, and only a routine an admin opted into "
        "sandbox tools searches then"
    ),
}

# The search tool's name in a source spec and in each provider's own.
_NATIVE_NAMES = frozenset({"web_search", "google_search"})


def sources_block() -> str:
    """The block sent in front of the user message on a turn with web search on."""
    return f'<web_search state="on">\n{GUIDANCE}\n</web_search>\n\n'


def sources_prefix(*, on: bool) -> str:
    """The block when web search is on for this turn, else ``""``."""
    return sources_block() if on else ""


def search_off_block(reason: SearchOff) -> str:
    """The block for a self-hosted reply whose agent wants search and gets none, and why."""
    return (
        f'<web_search state="off">\nWeb search is off for this reply: {OFF_REASONS[reason]}. '
        "If the person asks for something that needs it, tell them.\n</web_search>\n\n"
    )


def claude_searches(tools: Sequence[Any], toolset: SessionToolset | None = None) -> bool:
    """Whether a Claude agent's `tools`, with the place's overrides applied, offer web search."""
    dumped = [cast(dict[str, Any], tool) for tool in tools]
    if toolset is not None:
        dumped = toolset.apply_builtins(dumped)
    return builtin_enabled(cast(Any, dumped), "web_search") is True


def selfhosted_searches(*, asked: bool, unattended: bool, builtins: bool) -> bool:
    """Whether a self-hosted reply carries the gateway's web search.

    The gateway runs it inside the model request, where nobody can pause or refuse it, so an
    unattended reply searches only where its entry point's policy keeps built-ins on
    (`builtins`: a routine an admin opted into sandbox tools), as a Claude session keeps its
    toolset's search. `asked` is the agent's tools wanting it and its model listing it with a
    price. The request and the sources note both follow this.
    """
    return asked and (builtins or not unattended)


def native_searches(spec: AgentSpec | None) -> bool:
    """Whether an OpenAI or Gemini agent spec offers search without asking first.

    A search that must ask first is a named loss of the switch, so it is not on.
    """
    return spec is not None and any(
        tool.kind == "builtin" and tool.name in _NATIVE_NAMES and tool.permission == "auto"
        for tool in spec.tools or ()
    )
