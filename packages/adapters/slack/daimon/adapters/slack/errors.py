"""Plain error rendering for Slack adapter responses.

Maps known failures to two plain lines, what happened and what to do, and a
small `Ref`: the last six characters of the request id, logged in full with
the exception. Exception text never reaches the chat. Slack counterpart of
``discord/errors.py``; adapters cannot share the module because they must
not import each other.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import Any, cast

import aiohttp
import anthropic
import structlog
from cryptography.fernet import InvalidToken
from daimon.adapters.slack.blockkit import ERROR_COLOR
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_budget import ChannelBudgetError
from daimon.core.continuity.handoff import HandoffRefusedInSetupThread
from daimon.core.cron import InvalidScheduleError
from daimon.core.errors import AgentNameCollision, DaimonError, TurnError, UserFacingError
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.notebooks.publish import NotebookRateLimitError
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.slack_mrkdwn import escape_mrkdwn
from daimon.core.stores.access_policy import PolicyBusyError
from daimon.core.stores.direct_messages import DirectMessageBusy
from daimon.core.thread_handoff import ThreadHandoffRefused
from daimon.core.turn.errors import AdmissionDenied, SessionAgentMismatch
from daimon.core.turn.notices import PUBLISHING_HOLD_LINES, ai_service_copy, short_ref
from mux.errors import MuxError
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.exc import SQLAlchemyError
from ulid import ULID

log = structlog.get_logger(__name__)


TURN_ERRORS: tuple[type[Exception], ...] = (
    DaimonError,
    MAResolverMissError,
    MuxError,
    anthropic.APIError,
    SlackApiError,
    InvalidToken,
    SQLAlchemyError,
    aiohttp.ClientError,
    TimeoutError,
)
"""Every failure a turn may raise that its person is told about, wherever it was started:
a mention, a queued mention or a direct message."""


def generate_request_id() -> str:
    """Generate a ULID for request tracing."""
    return str(ULID())


@dataclass
class TurnFailure:
    """One turn's failure notice: the id behind its `Ref`, and whether the turn's own status
    card already shows it, so whoever started the turn does not post it again."""

    request_id: str = field(default_factory=generate_request_id)
    shown: bool = False


def bound_request_id() -> str:
    """The `rid` bound in this turn's log context, or a fresh one.

    Reusing it means the id on a failed turn's card finds every log line of
    that turn, not only the failure line.
    """
    rid = structlog.contextvars.get_contextvars().get("rid")
    return rid if isinstance(rid, str) and rid else generate_request_id()


# "Daimon can't answer here": the same words on every platform; only the
# command name differs (Teams says `setup`).
NOT_SET_UP_NOTICE = (
    "Daimon isn't set up in this channel yet.\n\nAsk an admin to run `/agent-setup`."
)
SETUP_OUT_OF_DATE_NOTICE = (
    "This channel's setup is out of date.\n\nAsk an admin to check `/agent-setup`."
)
# What someone from another workspace (Slack Connect) is told: they cannot run
# `/agent-setup`, so they are pointed at the people who can.
_NOT_SET_UP_FOREIGN = (
    "Daimon isn't set up in this channel yet.\n\n"
    "Ask someone in the workspace that added Daimon to set it up."
)
_SETUP_OUT_OF_DATE_FOREIGN = (
    "This channel's setup is out of date.\n\n"
    "Ask someone in the workspace that added Daimon to check it."
)


def not_set_up_notice(*, foreign: bool = False) -> str:
    """The not-set-up notice; `foreign` words it for a member of another workspace."""
    return _NOT_SET_UP_FOREIGN if foreign else NOT_SET_UP_NOTICE


def setup_out_of_date_notice(*, foreign: bool = False) -> str:
    """The setup-out-of-date notice, for the same two audiences."""
    return _SETUP_OUT_OF_DATE_FOREIGN if foreign else SETUP_OUT_OF_DATE_NOTICE


# Daimon's own short-lived contention (an admin's settings write held the policy
# fence past the wait): nothing is wrong, and the same message works in a moment.
_DAIMON_BUSY = ("Daimon is busy right now.", "Try again in a moment.")
_AI_UNREACHABLE = ("Daimon couldn't reach its AI service.", "Try again in a minute.")
_AI_REFUSED = ("Daimon's AI service couldn't accept the request.", "Ask an admin to check it.")
_NO_PERMISSION = (
    "Daimon doesn't have permission to do that in Slack.",
    "Ask a workspace admin to check Daimon's permissions and reinstall it.",
)
_CANT_CONNECT = (
    "Daimon can't connect to this Slack workspace.",
    "Tell the team running Daimon.",
)
_PLATFORM_REFUSED = ("Slack didn't accept that.", "Try again.")
_OUR_SIDE = (
    "Something went wrong on our side.",
    "Try again. If it keeps happening, tell an admin.",
)
_SESSION_AGENT_MISMATCH = (
    "This conversation belongs to another agent. Your work is kept. "
    "To use a different agent, start a new conversation."
)


def _guidance(exc: BaseException) -> str | None:
    """Fixed, reviewed copy for our own errors, or None for every other failure.

    `UserFacingError` is the one class whose text is shown: it is raised only
    with copy written for people. Every other branch is a fixed sentence.
    """
    if isinstance(exc, TurnError) and isinstance(exc.cause, Exception):
        return _guidance(exc.cause)
    if isinstance(exc, AgentNameCollision):
        return "This workspace already has an agent with that name. Pick a different name."
    if isinstance(exc, UserFacingError):
        return str(exc)
    if isinstance(exc, DirectMessageBusy):
        return (
            "A reply is still running. Wait for it to finish before starting another conversation."
        )
    if isinstance(exc, HandoffRefusedInSetupThread):
        return (
            "This setup conversation can't change agents. Start a new thread to use another agent."
        )
    if isinstance(exc, ThreadHandoffRefused):
        return (
            "This conversation can't change agents. "
            "Ask an admin to check the agent and channel settings."
        )
    if isinstance(exc, ChannelBudgetError):
        return "That spending budget isn't valid. Check its amount and time window, then try again."
    if isinstance(exc, NotebookRateLimitError):
        return "The notebook publishing limit has been reached. Try again later."
    if isinstance(exc, InvalidScheduleError):
        return "That schedule isn't valid. Check its cron expression and timezone, then try again."
    return None


def _cause_lines(exc: BaseException) -> tuple[str, str]:
    """What happened and what to do, by cause. Never the exception's text."""
    if isinstance(exc, TurnError) and isinstance(exc.cause, Exception):
        return _cause_lines(exc.cause)
    if isinstance(exc, AdmissionDenied) and exc.cause == "publishing_hold_unavailable":
        return PUBLISHING_HOLD_LINES
    if isinstance(exc, (PolicyBusyError, FenceUnavailable)):
        return _DAIMON_BUSY
    if (service := ai_service_copy(exc)) is not None:
        return service
    if isinstance(exc, anthropic.APIStatusError):
        if 400 <= exc.status_code < 500:
            return _AI_REFUSED
        return _AI_UNREACHABLE
    if isinstance(exc, anthropic.APIError):
        # Connection failures, timeouts and errors with no status.
        return _AI_UNREACHABLE
    if isinstance(exc, SlackApiError):
        response = cast(Any, exc.response)  # pyright: ignore[reportUnknownMemberType]  # SlackApiError.response is untyped
        if response.get("error") == "missing_scope":
            return _NO_PERMISSION
        return _PLATFORM_REFUSED
    if isinstance(exc, InvalidToken):
        # A stored bot token could not be decrypted: an operator problem.
        return _CANT_CONNECT
    return _OUR_SIDE


def _rendered(exc: Exception, request_id: str, *, mrkdwn: bool = True) -> tuple[str, str | None]:
    """The message and its `Ref` line (None without a request id), logging the full id.

    With `mrkdwn` the message is escaped for a mrkdwn field, so `UserFacingError`
    text can never turn into a live mention or link; without it the message is
    plain text for a field that escapes on its own.
    """
    if isinstance(exc, SessionAgentMismatch):
        return _SESSION_AGENT_MISMATCH, None  # its own wording, unchanged
    guidance = _guidance(exc)
    if guidance is not None:
        message = escape_mrkdwn(guidance) if mrkdwn else guidance
    else:
        message = "\n\n".join(_cause_lines(exc))
    if not request_id:
        return message, None
    ref = short_ref(request_id)
    log.warning(
        "error.rendered",
        rid=request_id,
        ref=ref,
        error_type=type(exc).__name__,
        exc_info=exc,
        causes=backend_refusal_causes(exc),
    )
    return message, f"Ref {ref}"


def render_error(exc: Exception, *, request_id: str) -> str:
    """Plain mrkdwn for a failure: what happened, what to do, then `Ref XXXXXX`.

    Lines are separated by a blank line. The ref is the last six characters
    of `request_id`; the full id and the exception are logged here so support
    can find the failure from it. No exception text reaches the chat. Where
    the message can carry blocks, use `render_error_payload` so the ref is
    drawn small.
    """
    message, ref = _rendered(exc, request_id)
    return message if ref is None else f"{message}\n\n_{ref}_"


def _error_blocks(message: str, ref: str | None) -> list[dict[str, Any]]:
    blocks: list[dict[str, Any]] = [
        {"type": "section", "text": {"type": "mrkdwn", "text": message}}
    ]
    if ref is not None:
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": ref}]})
    return blocks


def render_error_text(exc: Exception, *, request_id: str) -> str:
    """`render_error` as plain text, for a field that escapes its own content.

    Same lines and the same logged ref, without mrkdwn escaping or italics.
    """
    message, ref = _rendered(exc, request_id, mrkdwn=False)
    return message if ref is None else f"{message}\n\n{ref}"


def render_error_payload(exc: Exception, *, request_id: str) -> dict[str, Any]:
    """`text` and `blocks` for a failure message: the ref in a small context block."""
    message, ref = _rendered(exc, request_id)
    return {
        "text": message if ref is None else f"{message}\n\n_{ref}_",
        "blocks": _error_blocks(message, ref),
    }


def render_error_notice(exc: Exception, *, request_id: str) -> dict[str, Any]:
    """`render_error_payload` as the red-barred notice a failure outside a reply uses."""
    message, ref = _rendered(exc, request_id)
    return {
        "attachments": [
            {
                "color": ERROR_COLOR,
                "fallback": message if ref is None else f"{message}\n\n{ref}",
                "blocks": _error_blocks(message, ref),
            }
        ]
    }


def build_error_view(exc: Exception, *, title: str, request_id: str) -> dict[str, Any]:
    """Modal that replaces a "Loading…" placeholder when the background fetch fails.

    ``title`` must match the placeholder's title so the modal does not visibly
    change identity when ``views.update`` swaps the content.
    """
    return {
        "type": "modal",
        "title": {"type": "plain_text", "text": title},
        "close": {"type": "plain_text", "text": "Close"},
        "blocks": render_error_payload(exc, request_id=request_id)["blocks"],
    }


async def surface_command_error(
    client: AsyncWebClient,
    exc: Exception,
    *,
    request_id: str,
    title: str,
    view_id: str,
    channel_id: str,
    user_id: str,
) -> None:
    """Show a slash-command failure to the invoker.

    With a ``view_id`` the open Loading… modal is replaced in place; without
    one (``views.open`` itself failed, or the command has no modal) the error
    goes out as an ephemeral. A failure of the notice itself is swallowed —
    the original exception has already been logged and captured, and there
    is nowhere further to report.
    """
    with contextlib.suppress(SlackApiError):
        if view_id:
            await client.views_update(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                view_id=view_id,
                view=build_error_view(exc, title=title, request_id=request_id),
            )
        else:
            await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                channel=channel_id,
                user=user_id,
                **render_error_notice(exc, request_id=request_id),
            )
