"""Plain words for a turn that stopped or was refused, shared by all adapters."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

import anthropic
from daimon.core.anthropic_spend import spend_limit_error
from daimon.core.errors import TurnError
from daimon.core.github_app_session import GitHubTokenMintUnavailable
from daimon.core.platform_words import Place, words_for
from daimon.core.stores.domain import CHAT_PLATFORMS, ChatPlatform
from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied, BackendRefusalCause
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.turn.status_lines import format_duration
from daimon.core.turn.termination import TerminationReason, termination_reason
from mux.contracts.config import DEFAULT_BACKEND
from mux.drivers.selfhosted.wire import ACTION_NOT_PENDING, CLEANUP_EXHAUSTED, SANDBOX_LOST
from mux.errors import ProviderError
from mux.profiles import INLINE_REUSE, MANAGED_AGENTS, PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP

__all__ = [
    "USAGE_LIMIT_LINES",
    "ai_service_copy",
    "RefusalNouns",
    "TerminationNotice",
    "admission_refusal_text",
    "fit_notice",
    "is_stuck_session",
    "lost_files_copy",
    "render_termination_notice",
    "short_ref",
    "stale_approval_copy",
]

_IN_FLIGHT_SHOWN = 5
_SERVERS_SHOWN = 3
_NAME_MAX = 60
_STUCK_SESSION_MARK = "waiting on responses to events"


def short_ref(request_id: str) -> str:
    """The last six characters of a request id, for a person to quote."""
    return request_id[-6:].upper()


def is_stuck_session(reason: TerminationReason, error: BaseException | None) -> bool:
    """Whether MA refused a session still waiting on old confirmations."""
    if reason is not TerminationReason.UPSTREAM or not isinstance(error, TurnError):
        return False
    cause = error.cause
    return isinstance(cause, anthropic.BadRequestError) and _STUCK_SESSION_MARK in str(cause)


@dataclass(frozen=True, slots=True)
class _Copy:
    title: str
    next_step: str
    dm_next_step: str | None = None


_RETRY = "@mention Daimon to try again."
_CARRY = "@mention Daimon to carry on."
# Names who can top up and where: `{billing}` is the platform's billing command, and
# `{Who}` is "An admin", or for a sender from another organisation, who to ask instead.
_TOP_UP = "{Who} can top up with {billing}."

USAGE_LIMIT_LINES = (
    "Daimon has reached its usage limit.",
    "Ask the team running it to check the limit.",
)
"""The AI account's spending limit or credit is used up, on every platform."""

_COPY: dict[TerminationReason, _Copy] = {
    TerminationReason.INTERRUPTED: _Copy(
        "Stopped. Changes already made stay made.", _CARRY, "Send a message to carry on."
    ),
    TerminationReason.INTERRUPT_TIMEOUT: _Copy(
        "Stopping, but not confirmed. It may still be finishing.",
        "Wait a minute before you @mention Daimon again.",
        "Wait a minute before you send a message again.",
    ),
    TerminationReason.CONNECTION_LOST: _Copy(
        "Lost the connection. Daimon may still be working.",
        "@mention Daimon to ask what it finished.",
        "Send a message to ask what it finished.",
    ),
    TerminationReason.UPSTREAM: _Copy(
        "Daimon's AI service failed on this reply.", _RETRY, "Send your message again."
    ),
    TerminationReason.REFUSED: _Copy(
        "Daimon's AI declined this request.",
        "Rephrase it and @mention Daimon again.",
        "Rephrase it and send it again.",
    ),
    TerminationReason.RATE_LIMITED: _Copy("Daimon's AI service is busy.", "Try again in a minute."),
    TerminationReason.SESSION_TERMINATED: _Copy(
        "Daimon stopped mid-reply. Its working files may be gone.",
        _CARRY,
        "Send a message to carry on.",
    ),
    TerminationReason.MCP_DEGRADED_EMPTY: _Copy(
        "The connection to {servers} failed, so there's no reply.",
        "Ask to reconnect it, or ask again without it.",
    ),
    TerminationReason.RETRYING_UNSETTLED: _Copy(
        "The AI kept failing, so there's no reply.",
        "Wait a moment, then @mention Daimon again.",
        "Wait a moment, then send your message again.",
    ),
    TerminationReason.REQUIRES_ACTION: _Copy(
        "Daimon couldn't get the approval it needed.", _RETRY, "Send your message again."
    ),
    TerminationReason.CEILING: _Copy(
        "This took too long, so Daimon stopped waiting.", _RETRY, "Send your message again."
    ),
    TerminationReason.RECOVERY_CANCELLED: _Copy(
        "Stopped. Daimon lost its working files.", _CARRY, "Send a message to carry on."
    ),
    TerminationReason.RECOVERY_FAILED: _Copy(
        "Daimon lost its working files and couldn't continue.",
        _RETRY,
        "Send your message again.",
    ),
    TerminationReason.ADMISSION_CONCURRENCY_SHED: _Copy(
        "Daimon is too busy right now.",
        "@mention Daimon again in a moment.",
        "Send your message again in a moment.",
    ),
    TerminationReason.ADMISSION_BALANCE_DEPLETED: _Copy(
        "Your team's Daimon credit has run out.", _TOP_UP
    ),
    TerminationReason.ADMISSION_CAP_EXCEEDED: _Copy(
        "You've used your monthly limit.", "Ask the team running Daimon to raise it."
    ),
    TerminationReason.ADMISSION_CHANNEL_BUDGET_EXCEEDED: _Copy(
        "This channel's budget is used up.", "An admin can raise it."
    ),
    TerminationReason.ADMISSION_CHANNEL_PROTECTED: _Copy(
        "Daimon can't reply in this channel.", "Ask somewhere else, or ask an admin."
    ),
    TerminationReason.ADMISSION_AGENT_PINNED_ELSEWHERE: _Copy(
        "{agent} only works in other channels.", "Ask it there."
    ),
    TerminationReason.ADMISSION_CHANNEL_ISOLATED: _Copy(
        "This channel only uses its own agents.", "Ask an admin to pick one."
    ),
    TerminationReason.ADMISSION_DENIED: _Copy(
        "Daimon couldn't accept this request.", "Ask an admin."
    ),
    TerminationReason.MISSING_CONFIG: _Copy(
        "Daimon isn't set up in this channel yet.", "Ask {who} to {verb} {setup}."
    ),
    TerminationReason.RESOLVER_MISS: _Copy(
        "This channel's setup is out of date.", "Ask {who} to check {setup}."
    ),
    TerminationReason.SESSION_PREPARATION_FAILED: _Copy(
        "A settings change hasn't applied yet.",
        "@mention Daimon again in a little while.",
        "Send your message again in a little while.",
    ),
    TerminationReason.SESSION_BUSY: _Copy(
        "Daimon is still working in this conversation.",
        "Wait for it to finish, then @mention Daimon.",
        "Wait for it to finish, then send a message.",
    ),
    TerminationReason.SESSION_AGENT_MISMATCH: _Copy(
        "{agent} can't continue this conversation.",
        "Start a new conversation to talk to it.",
    ),
}
_FALLBACK = _Copy("Something went wrong.", _RETRY, "Send your message again.")


@dataclass(frozen=True, slots=True)
class RefusalNouns:
    """Platform nouns and command spelling for a refusal."""

    scope: str
    admin: str
    billing: str
    setup: str = "`/agent-setup`"
    #: How a person reaches `setup`: "run" a slash command, "send" a Teams word.
    verb: str = "run"
    #: Who to ask for what needs an admin; for a sender from another organisation, who
    #: acts for them, since Teams opens no private chat with them.
    who: str = "an admin"

    @classmethod
    def for_platform(
        cls, platform: ChatPlatform, *, place: Place = "channel", foreign: bool = False
    ) -> RefusalNouns:
        """The nouns and commands `platform` uses, from the shared table.

        `foreign` marks a sender from another organisation, who has no private chat with Daimon."""
        words = words_for(platform)
        return cls(
            scope=words.space,
            admin=words.admin,
            billing=words.top_up(place=place, foreign=foreign),
            setup=words.phrase("setup", place=place, foreign=foreign) or "an admin",
            verb=words.verb,
            who=words.host_admin if foreign and place != "dm" else "an admin",
        )

    @classmethod
    def for_caller(cls, platform: str | None, *, place: Place = "channel") -> RefusalNouns:
        """`for_platform` when the caller's platform is a chat platform, else words
        that name no command (a CLI or an MCP client with no chat behind it)."""
        if platform in CHAT_PLATFORMS:
            return cls.for_platform(platform, place=place)
        return cls(
            scope="workspace",
            admin="an admin",
            billing="the billing command",
            setup="the setup panel",
            verb="open",
        )


# A server that never had credit (a join with no signup credit): nothing "ran out".
_NO_CREDIT_YET = _Copy("Your team has no Daimon credit yet.", "{Who} can add some with {billing}.")

_REFUSALS: dict[AdmissionDenialReason, _Copy] = {
    "balance_depleted": _COPY[TerminationReason.ADMISSION_BALANCE_DEPLETED],
    "cap_exceeded": _COPY[TerminationReason.ADMISSION_CAP_EXCEEDED],
    "channel_budget_exceeded": _COPY[TerminationReason.ADMISSION_CHANNEL_BUDGET_EXCEEDED],
    "allowance_exhausted": _Copy("You've used your Daimon credit.", "Ask an admin to add more."),
    "invoker_not_allowed": _Copy(
        "Daimon can't accept your request here.", "Ask an admin to add you."
    ),
    "membership_unavailable": _Copy(
        "Server membership is temporarily unavailable.", "Try again in a minute."
    ),
    "runs_elsewhere": _COPY[TerminationReason.ADMISSION_AGENT_PINNED_ELSEWHERE],
    "own_agents_only": _COPY[TerminationReason.ADMISSION_CHANNEL_ISOLATED],
    "writers_none": _COPY[TerminationReason.ADMISSION_CHANNEL_PROTECTED],
    "client_requester": _Copy("I only answer in the channel we share.", "Mention me there."),
    "backend_unsupported": _Copy(
        "This agent's model provider can't run this conversation here.",
        "Ask {who} to check which provider {agent_mid} uses.",
    ),
    "provider_hold_cap_reached": _Copy(
        "Too many replies are running or still being settled on this model for this account.",
        "Try again in a few minutes.",
    ),
    "provider_setup_pending": _Copy(
        "Couldn't set up GPT for this {scope} yet.",
        "Try again shortly.",
    ),
    "provider_price_unavailable": _Copy(
        "Daimon can't price {model} right now, so it won't run it.",
        "Use another model, or try again later.",
    ),
    "provider_daily_cap_reached": _Copy(
        "Today's {model} budget for this {scope} is used up.",
        "It resets at midnight UTC; use another model until then.",
    ),
    "provider_daily_ceiling_reached": _Copy(
        "Today's {provider} budget for this Daimon install is used up.",
        "It resets at midnight UTC; use another provider until then.",
    ),
}
# A failed preparation shown without a reference never asks the person to give one.
_PREPARATION_FAILED_UNREFERENCED = _Copy(
    "Daimon couldn't get {agent_mid} ready on {provider}.",
    "Try again; if it keeps happening, tell {who}.",
)
PUBLISHING_HOLD_LINES = (
    "This agent can't answer here with this model while publishing needs approval.",
    "Ask an admin to set up this model's tools and approval cards, or choose another model.",
)
# A provider refusal names its real cause and the chat words that fix it.
_BACKEND_REFUSALS: dict[BackendRefusalCause, _Copy] = {
    "channel_pin": _Copy(
        "This channel is pinned to {provider}, which can't run here.",
        'Ask {who} to say "clear this channel\'s pin", so {agent_mid} answers on its own provider.',
    ),
    "provider_not_allowed": _Copy(
        "{Provider} isn't turned on for this {scope}.",
        'Ask {who} to turn it on, or to say "switch {agent_mid} to {default}".',
    ),
    "provider_not_configured": _Copy(
        "{Provider} isn't set up on this Daimon install yet.",
        "Ask whoever runs Daimon to add the {provider} key.",
    ),
    "agent_backend": _Copy(
        "{agent} runs on {provider}, which isn't set up here yet.",
        'Ask {who} to say "switch {agent_mid} to {default}", or to finish setting up {provider}.',
    ),
    # Nothing is missing (a blip, or a change mid-read): the same message works shortly.
    "preparation_busy": _Copy(
        "Daimon couldn't get {agent_mid} ready on {provider} just now.",
        "Try again in a minute.",
    ),
    # The cause is unknown, so never claim the provider isn't set up.
    "preparation_failed": _Copy(
        "Daimon couldn't get {agent_mid} ready on {provider}.",
        "Try again; if it keeps happening, give {who} the reference below.",
    ),
    "publishing_hold_unavailable": _Copy(*PUBLISHING_HOLD_LINES),
    "channel_row_missing": _Copy(
        "This channel is pinned to {provider}, which isn't set up for it yet.",
        'Ask whoever runs Daimon to set it up, or ask {who} to say "clear this channel\'s pin".',
    ),
    "provider_busy": _Copy(
        "{Provider} is busy with other conversations right now.",
        "Try again in a minute.",
    ),
    "provider_cooling": _Copy(
        "{Provider} asked Daimon to slow down.",
        "Try again in a few minutes, or ask {who} to switch {agent_mid} to {default}.",
    ),
    "anthropic_unconfigured": _Copy(
        "{agent} runs on Anthropic, which isn't set up on this Daimon install.",
        "Ask {who} to make a copy of {agent_mid} on another provider, or ask whoever runs"
        " Daimon to add the Anthropic key.",
    ),
    "record_on_claude": _Copy(
        "{agent} is one of Daimon's own agents, which Claude can't run.",
        "Ask {who} to switch {agent_mid} to another provider, or to clear any Claude pin here.",
    ),
    # The provider no longer holds this thread's conversation or files (idle too long).
    "session_lost": _Copy(
        "This conversation can't be continued.",
        "Start a new thread to keep going.",
    ),
    "model_unavailable": _Copy(
        "This model isn't offered here any more.",
        "Pick another model.",
    ),
    "tool_limits": _Copy(
        "This {scope} limits the agent's tools, and {provider} can't apply that limit.",
        'Ask {who} to turn those tools back on, or to say "switch {agent_mid} to {default}".',
    ),
    "network_limits": _Copy(
        "This {scope} limits internet access, and {provider} runs on its host's network.",
        "Ask {who} to pick an environment with open internet access for this {scope}, or to"
        ' say "switch {agent_mid} to {default}".',
    ),
}
_PROVIDER_NAMES = {
    MANAGED_AGENTS.provider: "Anthropic",
    PERSISTENT_WORKSPACE.provider: "OpenAI",
    INLINE_REUSE.provider: "Gemini",
    LOOP.provider: "a self-hosted model",
}


def _model_label(model: str | None) -> str:
    from daimon.core.agent_model_names import model_name
    from mux.contracts.ids import ModelRef

    if not model:
        return "model"
    provider = (
        INLINE_REUSE.provider
        if model.startswith(INLINE_REUSE.provider)
        else PERSISTENT_WORKSPACE.provider
    )
    return model_name(ModelRef(provider=provider, id=model))


def provider_name(provider: str | None) -> str:
    """How copy names a model provider: "OpenAI", or "a model provider" when unknown."""
    return _PROVIDER_NAMES.get(provider or "", "a model provider")


def uses_phrase(provider: str | None, model: str | None) -> str:
    """What an agent runs on, as a person says it: "Gemini 4 Argon", else the provider.

    A self-hosted model keeps its id, which has no everyday name.
    """
    from daimon.core.agent_model_names import model_name
    from mux.contracts.ids import ModelRef, Provider

    if not model:
        return provider_name(provider)
    if provider is None or provider == LOOP.provider:
        return f"{provider_name(provider)} ({model})"
    return model_name(ModelRef(provider=cast("Provider", provider), id=model))


def conversations_follow_line(
    agent: str | None, target: str | None, before: str | None = None
) -> str:
    """What a provider switch does to existing conversations: each person's own
    conversation follows it on their next message; a shared one stays (#1495).

    `target` None is "use the default"; `before` None is unknown here.
    """
    who = agent or "this agent"
    if before is not None and (target or DEFAULT_BACKEND) == before:
        return (
            f"Each person's own conversation with {who} moves to the new setting on their "
            "next message; shared threads keep the current one."
        )
    stays = f"on {provider_name(before)}" if before is not None else "on their current provider"
    return (
        f"Each person's own conversation with {who} moves to "
        f"{provider_name(target or DEFAULT_BACKEND)} on their next message; shared threads "
        f"stay {stays}."
    )


def switched_meanwhile_text(agent: str, now_on: str | None, wanted: str | None) -> str:
    """Two switches of one agent at once: the other landed first. The same on every platform."""
    where = f"; it's now on {provider_name(now_on)}" if now_on else ""
    still = provider_name(wanted) if wanted else "that change"
    return f"Someone just switched {agent}{where}. Ask again if you still want {still}."


def default_agent_switch_text(agent: str, wanted: str, *, place: str, me: bool) -> str:
    """A chat switch of the server's default agent, not said to be for everyone."""
    provider = provider_name(wanted)
    return (
        f"Switching {agent} changes it for everyone on this {place}. To try {provider} "
        f"just here, I can switch only this conversation to {provider}, or make a copy of "
        f"{'me' if me else agent} on {provider}."
    )


_DM_REFUSALS: dict[AdmissionDenialReason, _Copy] = {
    "runs_elsewhere": _Copy("{agent} only works in other channels.", "Ask it there."),
    "own_agents_only": _Copy("This channel only uses its own agents.", "Ask in that channel."),
    "writers_none": _Copy(
        "Daimon can't reply in this channel.", "Ask somewhere else, or ask an admin."
    ),
}


def admission_refusal_text(
    reason: AdmissionDenialReason,
    nouns: RefusalNouns,
    *,
    bot_name: str | None = None,
    agent_name: str | None = None,
    in_dm: bool = False,
    cause: BackendRefusalCause | None = None,
    provider: str | None = None,
    request_id: str | None = None,
) -> str:
    """Two approved lines for an admission refusal, as one text.

    `request_id` adds a `Ref` line (its last six characters) that a person can quote
    to an admin, who finds the refusal's log lines by it."""
    lines = admission_refusal_lines(
        reason,
        nouns,
        bot_name=bot_name,
        agent_name=agent_name,
        in_dm=in_dm,
        cause=cause,
        provider=provider,
        referenced=request_id is not None,
    )
    ref = (f"Ref {short_ref(request_id)}",) if request_id is not None else ()
    return "\n\n".join((*lines, *ref))


def admission_refusal_lines(
    reason: AdmissionDenialReason,
    nouns: RefusalNouns,
    *,
    bot_name: str | None = None,
    agent_name: str | None = None,
    in_dm: bool = False,
    cause: BackendRefusalCause | None = None,
    provider: str | None = None,
    referenced: bool = False,
) -> tuple[str, str]:
    """The two approved lines for an admission refusal: what happened, what to do.

    `bot_name` remains accepted for adapter callers; a pinned agent's name
    must come from `agent_name`, not the deployment bot's display name.
    A `backend_unsupported` refusal with a `cause` names it and its fix.
    `referenced` says a `Ref` line is shown with these lines; without one, no
    line asks the person to pass a reference on.
    """
    copy = (_DM_REFUSALS.get(reason) if in_dm else None) or _REFUSALS[reason]
    if reason == "backend_unsupported" and cause is not None:
        copy = _BACKEND_REFUSALS[cause]
        if cause == "preparation_failed" and not referenced:
            copy = _PREPARATION_FAILED_UNREFERENCED
    elif reason == "balance_depleted" and cause == "no_credit_yet":
        copy = _NO_CREDIT_YET
    agent = agent_name or "This agent"
    named = provider_name(provider)
    # A daily model cap refusal carries the model id where `provider` would be.
    model = (
        _model_label(provider)
        if reason in ("provider_daily_cap_reached", "provider_price_unavailable")
        else named
    )
    words = {
        "model": model,
        "agent": agent,
        "agent_mid": agent_name or "this agent",
        "provider": named,
        "default": provider_name(DEFAULT_BACKEND),
        "Provider": _capitalised(named),
        "scope": nouns.scope,
        "setup": nouns.setup,
        "billing": nouns.billing,
        "verb": nouns.verb,
        "who": nouns.who,
        "Who": _capitalised(nouns.who),
    }
    return copy.title.format(**words), copy.next_step.format(**words)


@dataclass(frozen=True, slots=True)
class TerminationNotice:
    """The two main lines and optional small work and reference lines."""

    reason: TerminationReason
    title: str
    next_step: str
    in_flight: tuple[str, ...] = ()
    finished_tools: int = 0
    request_id: str | None = None

    @property
    def headline(self) -> str:
        return self.title

    def work_line(self, quote: Callable[[str], str] = str) -> str | None:
        parts: list[str] = []
        if self.in_flight:
            parts.append(
                "Still running when it ended: "
                + _listed(self.in_flight, shown=_IN_FLIGHT_SHOWN, quote=quote)
                + "."
            )
        if self.finished_tools:
            noun = "tool call" if self.finished_tools == 1 else "tool calls"
            parts.append(f"Finished before that: {self.finished_tools} {noun}.")
        return " ".join(parts) or None

    @property
    def ref_line(self) -> str | None:
        return f"Ref {short_ref(self.request_id)}" if self.request_id else None

    def plain_text(self) -> str:
        lines = [self.title, self.next_step]
        if (work := self.work_line()) is not None:
            lines.append(work)
        if (ref := self.ref_line) is not None:
            lines.append(ref)
        return "\n\n".join(lines)


_STOPPED_ENDS = frozenset(
    {
        TerminationReason.INTERRUPTED,
        TerminationReason.INTERRUPT_TIMEOUT,
        TerminationReason.RECOVERY_CANCELLED,
    }
)
_NOT_STARTED_PREFIXES = ("admission_", "missing_config", "resolver_miss", "session_")
_STARTED_SESSION_ENDS = frozenset({TerminationReason.SESSION_TERMINATED})


def ended_label(reason: TerminationReason, elapsed_seconds: float) -> str:
    """What happened to a turn that gave no answer, and how long it ran: "Stopped after 3m 5s"."""
    if reason.value.startswith(_NOT_STARTED_PREFIXES) and reason not in _STARTED_SESSION_ENDS:
        return "Not started"
    took = format_duration(elapsed_seconds)
    if reason in _STOPPED_ENDS:
        return f"Stopped after {took}"
    if reason is TerminationReason.CEILING:
        return f"Timed out after {took}"
    return f"Ended with an error after {took}"


def render_termination_notice(
    reason: TerminationReason,
    *,
    state: TurnState | None = None,
    request_id: str | None = None,
    error: BaseException | None = None,
    in_dm: bool = False,
    setup_command: str = "`/agent-setup`",
    billing_command: str = "`/billing`",
    setup_verb: str = "run",
    admin: str = "an admin",
    agent_name: str | None = None,
) -> TerminationNotice | None:
    """Render one reason using the same words on every platform."""
    if reason is TerminationReason.COMPLETED:
        return None
    copy = _COPY.get(reason, _FALLBACK)
    failure = error or (state.error if state is not None else None)
    if reason is TerminationReason.UPSTREAM and ai_service_copy(failure) is not None:
        # An overload mid-reply keeps its reason (it is not a rate limit) but reads as busy.
        copy = _COPY[TerminationReason.RATE_LIMITED]
    quota = provider_quota_copy(failure)
    if any(isinstance(cause, GitHubTokenMintUnavailable) for cause in _error_chain(failure)):
        copy = _Copy(
            "GitHub access is temporarily unavailable.",
            "@mention Daimon to try again.",
            "Send your message again.",
        )
    elif quota is not None:
        copy = _Copy(*quota)
    elif any(
        isinstance(cause, AdmissionDenied) and cause.reason == "membership_unavailable"
        for cause in _error_chain(failure)
    ):
        copy = _REFUSALS["membership_unavailable"]
    elif any(
        isinstance(cause, ProviderError) and cause.native_code == "gemini_no_tools_loop"
        for cause in _error_chain(failure)
    ):
        # The model kept reaching for a tool this agent doesn't have.
        copy = _Copy(
            "Daimon couldn't answer that without tools.",
            "Ask again, a little more directly.",
        )
    elif _usage_limit_reached(failure):
        copy = _Copy(*USAGE_LIMIT_LINES)
    elif any(
        isinstance(cause, ProviderError) and cause.native_code == CLEANUP_EXHAUSTED
        for cause in _error_chain(failure)
    ):
        # A self-hosted harness sealed this conversation: its tools would not stop.
        copy = _Copy(
            "This conversation's tools stopped responding.",
            "Start a new conversation to carry on.",
        )
    elif (lost := lost_files_copy(failure) or stale_approval_copy(failure)) is not None:
        copy = _Copy(*lost)
    elif is_stuck_session(reason, error or (state.error if state is not None else None)):
        copy = _Copy(
            "This conversation is stuck on an earlier request.",
            "Start a new conversation to carry on.",
        )
    title = copy.title.format(
        servers="a tool",
        agent=agent_name or "This agent",
        setup=setup_command,
    )
    next_step = (copy.dm_next_step if in_dm and copy.dm_next_step else copy.next_step).format(
        setup=setup_command,
        billing=billing_command,
        verb=setup_verb,
        who=admin,
        Who=_capitalised(admin),
    )
    in_flight: tuple[str, ...] = ()
    finished = 0
    if state is not None:
        tools = [b for b in state.content if isinstance(b, ToolUseBlock)]
        in_flight = tuple(b.name for b in tools if b.status == "pending")
        finished = sum(1 for b in tools if b.status != "pending")
        if copy is _COPY[TerminationReason.MCP_DEGRADED_EMPTY] and state.mcp_failures:
            names = _listed([f.server_name for f in state.mcp_failures], shown=_SERVERS_SHOWN)
            if len(state.mcp_failures) == 1:
                title = copy.title.format(
                    servers=names, agent=agent_name or "This agent", setup=setup_command
                )
            else:
                title = f"The connections to {names} failed, so there's no reply."
        # A quota's or a usage limit's own words already say when to retry, or that
        # waiting won't help.
        if (
            reason is TerminationReason.RATE_LIMITED
            and state.rate_limit_until is not None
            and copy is _COPY[TerminationReason.RATE_LIMITED]
        ):
            next_step = f"Try again after {_clock(state.rate_limit_until)}."
    return TerminationNotice(
        reason=reason,
        title=title,
        next_step=next_step,
        in_flight=in_flight,
        finished_tools=finished,
        request_id=request_id,
    )


def lost_files_copy(error: BaseException | None) -> tuple[str, str] | None:
    """Plain words for a self-hosted reply whose working files are gone, else None.

    A reply waiting on an approval loses them when its volume does; the next message starts
    a fresh reply in the same conversation."""
    if any(
        isinstance(cause, ProviderError) and cause.native_code == SANDBOX_LOST
        for cause in _error_chain(error)
    ):
        return (
            "This reply couldn't continue: its working files are gone.",
            "Your next message starts a fresh reply.",
        )
    return None


def stale_approval_copy(error: BaseException | None) -> tuple[str, str] | None:
    """Plain words for a self-hosted decision nothing waits for (a stale or old card), else None.

    The working files are intact; only that approval no longer leads anywhere."""
    if any(
        isinstance(cause, ProviderError) and cause.native_code == ACTION_NOT_PENDING
        for cause in _error_chain(error)
    ):
        return ("This approval is no longer waiting.", "Send your request again to carry on.")
    return None


def provider_quota_copy(error: BaseException | None) -> tuple[str, str] | None:
    """Plain words for a provider quota refusal anywhere in `error`'s chain, else None.

    A model this deployment's provider plan gives no quota at all, or one that
    is only rate-limited for now.
    """
    for cause in _error_chain(error):
        if isinstance(cause, ProviderError) and cause.category == "rate_limited":
            if cause.native_code not in ("quota_zero", "quota_daily", "quota_exhausted"):
                continue
            model = _model_words(cause.native_param)
            if cause.native_code == "quota_zero":
                return (
                    f"{_capitalised(model)} isn't available on this server's Google plan.",
                    "Pick another model or ask an admin to upgrade it.",
                )
            if cause.native_code == "quota_daily":
                return (
                    f"Today's Google quota for {model} is used up.",
                    "It refills daily; use another model until then, or ask an admin to raise it.",
                )
            return (
                f"Google is rate-limiting {model} right now.",
                "Try again in a minute.",
            )
    return None


def _usage_limit_reached(error: BaseException | None) -> bool:
    """Whether the AI account's spending limit or credit is used up: no wait clears it."""
    return spend_limit_error(error) is not None or any(
        isinstance(cause, ProviderError) and cause.native_error_code == "insufficient_quota"
        for cause in _error_chain(error)
    )


def ai_service_copy(error: BaseException | None) -> tuple[str, str] | None:
    """Plain words for an AI service that is too busy to answer or out of its usage limit
    (`error`, or a `TurnError`'s cause), else None: the same words whichever app shows them
    and however far the turn got."""
    if _usage_limit_reached(error):
        return USAGE_LIMIT_LINES
    cause = error.cause if isinstance(error, TurnError) else error
    if isinstance(cause, ProviderError):
        if (quota := provider_quota_copy(cause)) is not None:
            return quota  # A model the plan gives no quota names that, not "busy".
        busy = termination_reason(cause) is TerminationReason.RATE_LIMITED
    else:
        busy = isinstance(cause, anthropic.APIStatusError) and cause.status_code in (429, 529)
    copy = _COPY[TerminationReason.RATE_LIMITED]
    return (copy.title, copy.next_step) if busy else None


def _model_words(model_id: str | None) -> str:
    """ "Gemini 4 Argon" for a known id, else "this model"."""
    if not model_id:
        return "this model"
    from daimon.core.agent_model_names import model_name
    from mux.contracts.ids import ModelRef

    return model_name(ModelRef(provider=INLINE_REUSE.provider, id=model_id))


def _capitalised(text: str) -> str:
    return text[:1].upper() + text[1:]


def _error_chain(error: BaseException | None) -> list[BaseException]:
    chain: list[BaseException] = []
    while error is not None and error not in chain:
        chain.append(error)
        next_error = error.cause if isinstance(error, TurnError) else error.__cause__
        error = next_error if isinstance(next_error, BaseException) else None
    return chain


def _clock(at: datetime) -> str:
    return at.astimezone(UTC).strftime("%H:%M UTC")


def _clip(value: str, limit: int) -> str:
    return value if len(value) <= limit else value[: limit - 1] + "…"


def _listed(names: Sequence[str], *, shown: int, quote: Callable[[str], str] = str) -> str:
    listed = ", ".join(quote(_clip(name, _NAME_MAX)) for name in names[:shown])
    hidden = len(names) - shown
    return f"{listed} and {hidden} more" if hidden > 0 else listed


def fit_notice(lines: Sequence[str], *, tail: str | None, limit: int) -> str:
    """Join spaced notice blocks, clipping the body while keeping a short ref."""
    body = "\n\n".join(lines)
    if tail is None:
        return _clip(body, limit)
    room = limit - len(tail) - 2
    return f"{_clip(body, room)}\n\n{tail}"
