"""The cards a web turn ends on when it can't answer."""

from __future__ import annotations

import uuid
from typing import Literal

from daimon.core.errors import UserFacingError
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.stores.domain import WebRefusalCard
from daimon.core.turn.admission import AdmissionDenied, MissingTurnConfigError
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.notices import (
    RefusalNouns,
    admission_refusal_lines,
    ai_service_copy,
    provider_name,
)
from mux.profiles.selfhosted import LOOP

# Every way spending is stopped reads the same to the person: ask an admin for credit.
_OUT_OF_CREDIT = frozenset(
    {"balance_depleted", "cap_exceeded", "channel_budget_exceeded", "allowance_exhausted"}
)
_SHARED_COPY = frozenset(
    {"provider_daily_cap_reached", "provider_daily_ceiling_reached", "membership_unavailable"}
)


def _refusal(
    title: str, body: str, help: str, action: Literal["switch_back_to_claude"] | None = None
) -> WebRefusalCard:
    return WebRefusalCard(
        id=f"c_{uuid.uuid4().hex[:12]}", title=title, body=body, help=help, action=action
    )


_NO_ANSWER = "No answer was given."
#: For a saved key whose request does not say which agent asked.
KEY_SAVED = "The key is saved.\nAsk again and the current agent will pick it up."
_NOBODY = "No agent is available to you."
#: The same, where a control is refused instead of a message.
NOBODY_LINE = f"{_NOBODY} Ask an admin."


def nobody() -> WebRefusalCard:
    """The agent that answers this chat is not open to this person."""
    return _refusal(_NOBODY, _NO_ANSWER, "Ask an admin.")


def not_read(name: str | None) -> WebRefusalCard:
    """Another agent answers than the one the message was written to: `name`, or None where
    the person may not know it. The message stays in the chat, and no agent reads it."""
    return _refusal(
        "Your message wasn't read.",
        f"{name or 'Another agent'} answers here now.",
        f"Send it again to ask {name or 'that agent'}.",
    )


def not_run(notice: str) -> WebRefusalCard:
    """The card for work that waited here and did not run; `notice` is core's own words."""
    what, _, todo = notice.partition("\n")
    return _refusal("This did not go on.", what, todo)


def _shared(err: AdmissionDenied) -> WebRefusalCard:
    """The card for a refusal worded once in core, so the web says what chat says."""
    title, help = admission_refusal_lines(
        err.reason, RefusalNouns.for_caller("web"), cause=err.cause, provider=err.provider
    )
    return _refusal(title, _NO_ANSWER, help)


def backend_refusal(err: AdmissionDenied, *, agent: str | None, admin: bool) -> WebRefusalCard:
    """The card for a provider refusal: its real cause, and the way back to Claude for an admin."""
    named = provider_name(err.provider)
    if err.cause == "publishing_hold_unavailable":
        return _shared(err)
    who = agent or "This agent"
    ask = "Ask an admin."
    way_back: Literal["switch_back_to_claude"] | None = "switch_back_to_claude" if admin else None
    match err.cause:
        case "channel_pin":
            return _refusal(
                f"This chat is pinned to {named}, which can't run here.",
                _NO_ANSWER,
                "Switch back to Claude." if admin else ask,
                way_back,
            )
        case "provider_not_configured" if err.provider == LOOP.provider:
            return _shared(err)
        case "provider_not_configured":
            return _refusal(
                f"{named} isn't set up here yet.",
                _NO_ANSWER,
                "Switch back to Claude, or add its key." if admin else ask,
                way_back,
            )
        case "agent_backend":
            return _refusal(
                f"{who} runs on {named}, which isn't set up here yet.",
                _NO_ANSWER,
                "Switch back to Claude, or finish setting it up." if admin else ask,
                way_back,
            )
        case "no_credit_yet":
            return _refusal(
                "Your team has no credit yet.", _NO_ANSWER, "Ask an admin to add credit."
            )
        case "preparation_busy":
            return _refusal(
                f"{who} isn't ready on {named} yet.", _NO_ANSWER, "Try again in a minute."
            )
        case "preparation_failed":
            return _refusal(
                f"{who} couldn't be set up on {named}.",
                _NO_ANSWER,
                "Try again in a moment, then ask an admin.",
            )
        case "channel_row_missing":
            return _refusal(
                f"{named} isn't set up for this chat's pin yet.",
                _NO_ANSWER,
                "Switch back to Claude." if admin else ask,
                way_back,
            )
        case "tool_limits":
            return _refusal(
                f"This chat's tool limits can't be applied on {named}.",
                _NO_ANSWER,
                "Switch back to Claude, or turn the tools back on." if admin else ask,
                way_back,
            )
        case "network_limits":
            return _refusal(
                f"This chat limits internet access, and {named} runs on its host's network.",
                _NO_ANSWER,
                "Switch back to Claude, or pick an environment with open internet access."
                if admin
                else ask,
                way_back,
            )
        case "harness_unreachable" | "certificate_unverified":
            return _shared(err)
        case "provider_busy" if err.provider == LOOP.provider:
            return _shared(err)
        case "provider_busy":
            return _refusal(
                f"{named} is busy with other chats.", _NO_ANSWER, "Try again in a minute."
            )
        case "provider_cooling":
            return _refusal(
                f"{named} asked to slow down.",
                _NO_ANSWER,
                "Try again in a few minutes, or switch back to Claude.",
            )
        case "anthropic_unconfigured":
            return _refusal(f"{who} runs on Anthropic, which isn't set up here.", _NO_ANSWER, ask)
        case "record_on_claude":
            return _refusal(
                f"{who} is one of Daimon's own agents, which Claude can't run.",
                _NO_ANSWER,
                "Switch it to another provider." if admin else ask,
            )
        case "session_lost" | "model_unavailable" | "host_rule":
            return _shared(err)
        case None:
            return _refusal(f"{named} can't run this chat here.", _NO_ANSWER, ask, way_back)


def failed(error: BaseException | None = None) -> WebRefusalCard:
    if (told := ai_service_copy(error)) is not None:
        return _refusal(told[0], _NO_ANSWER, told[1])
    return _refusal("Something went wrong.", "No answer was given.", "Try again in a moment.")


def busy() -> WebRefusalCard:
    return _refusal("Too many chats are running.", "No answer was given.", "Try again in a moment.")


def refusal_for(
    err: Exception, *, agent: str | None = None, agent_id: str | None = None, admin: bool = False
) -> WebRefusalCard:
    """The card for a turn that could not start; `agent` and `admin` word a provider refusal.
    Its button is for `agent_id`."""
    if isinstance(err, AdmissionDenied):
        if err.reason == "backend_unsupported":
            card = backend_refusal(err, agent=agent, admin=admin)
            return card if card.action is None else card.model_copy(update={"agent_id": agent_id})
        if err.cause == "no_credit_yet":
            return backend_refusal(err, agent=agent, admin=admin)
        if err.reason in _SHARED_COPY:
            return _shared(err)
        if err.reason in _OUT_OF_CREDIT:
            return _refusal(
                "Your credit has run out.", "No answer was given.", "Ask an admin to add credit."
            )
        if err.reason == "runs_elsewhere":
            return _refusal(
                "This agent only answers in its own channels.",
                "It can't chat here.",
                "Pick another agent, or ask an admin.",
            )
        return _refusal(
            "This agent can't answer you here.", "No answer was given.", "Ask an admin or an owner."
        )
    if isinstance(err, UserFacingError):
        title, _, help = str(err).partition("\n")
        return _refusal(title, "No answer was given.", help.strip() or "Start a new chat.")
    if isinstance(err, MissingTurnConfigError | MAResolverMissError):
        return _refusal(
            "This agent isn't available.", "It may have been removed.", "Start a new chat."
        )
    if isinstance(err, SessionBusyError):
        return _refusal(
            "This chat is still busy.", "No answer was given.", "Try again in a moment."
        )
    return failed(err)
