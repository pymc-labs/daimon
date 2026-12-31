"""Platform-neutral approval card words, states and Slack Block Kit rendering.

The card is posted pending and edited in place when answered, expired or
stopped. Discord, Slack and Teams draw the same ``ConfirmationCard`` so the
action and consequence stay consistent. Button tokens only route clicks to
the waiting turn; they are never shown as card copy.

Pure module: no I/O or clock reads.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any, Final, Literal

from daimon.core.confirmation import (
    AskedBy,
    ConfirmationAnswer,
    ConfirmationPrompt,
    asked_by_line,
)
from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "CONFIRMATION_ACTION_PATTERN",
    "CONFIRMATION_CUSTOM_ID_PREFIX",
    "ConfirmationCard",
    "ConfirmationCardState",
    "ConfirmationHow",
    "NOT_YOURS_MESSAGE",
    "NO_LONGER_PENDING_MESSAGE",
    "NOT_READY_MESSAGE",
    "EXPIRED_MESSAGE",
    "build_confirmation_blocks",
    "build_confirmation_card",
    "confirmation_card_text",
    "confirmation_custom_id",
    "parse_always_custom_id",
    "parse_confirmation_custom_id",
]

ConfirmationCardState = Literal["pending", "approved", "denied", "expired", "stopped"]
ConfirmationChoice = Literal["approve", "deny", "always", "details"]
ConfirmationHow = Literal["once", "always", "channel"]
CONFIRMATION_CUSTOM_ID_PREFIX: Final[str] = "dcf:"
CONFIRMATION_ACTION_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"^dcf:(?P<token>[A-Za-z0-9_-]{8,64}):(?P<choice>approve|deny|always|details)$"
)
NOT_YOURS_MESSAGE: Final[str] = "Only {requester} can approve or deny this request."
NO_LONGER_PENDING_MESSAGE: Final[str] = "This request was already answered."
EXPIRED_MESSAGE: Final[str] = "This request expired."
NOT_READY_MESSAGE: Final[str] = "This card was not ready yet. Press the button again."
#: The footer of a card nobody clicked before it expired. A card's expiry is capped
#: just before its turn's end, so a turn that ends first also reads this way.
ENDED_UNANSWERED_FOOTER: Final[str] = (
    "This request ended before anyone clicked. Ask again to redo it."
)
#: What a card nobody answered says in a direct message, with what to do next.
NOT_ANSWERED_HEADLINE: Final[str] = "Not answered in time."
NOT_ANSWERED_FOOTER: Final[str] = "Ask again if it still matters."
#: The footer of a card whose tool was allowed for good, in a direct message.
DIRECT_ALWAYS_FOOTER: Final[str] = "Always allowed."


class ConfirmationCard(BaseModel):
    model_config = ConfigDict(frozen=True)
    state: ConfirmationCardState
    headline: str
    detail_lines: tuple[str, ...] = ()
    consequence: str | None = None
    body: str | None = None
    footer: str | None
    token: str | None = None
    allow_always: bool = Field(default=False, exclude_if=lambda value: not value)
    answered_by_platform_user_id: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    asked_by: AskedBy | None = Field(default=None, exclude_if=lambda value: value is None)


def confirmation_custom_id(token: str, choice: ConfirmationChoice) -> str:
    return f"{CONFIRMATION_CUSTOM_ID_PREFIX}{token}:{choice}"


def parse_confirmation_custom_id(custom_id: str) -> tuple[str, ConfirmationAnswer] | None:
    """Return ``(token, answer)`` for an approval button, else ``None``.

    Details has its own handler and is never interpreted as an answer.
    """
    match = CONFIRMATION_ACTION_PATTERN.match(custom_id)
    if match is None or match["choice"] not in {"approve", "deny"}:
        return None
    return match["token"], "approved" if match["choice"] == "approve" else "denied"


def parse_always_custom_id(custom_id: str) -> str | None:
    """Return the token for an Always allow click, never a requester-only answer."""
    match = CONFIRMATION_ACTION_PATTERN.match(custom_id)
    return match["token"] if match is not None and match["choice"] == "always" else None


def parse_details_custom_id(custom_id: str) -> str | None:
    match = CONFIRMATION_ACTION_PATTERN.match(custom_id)
    return match["token"] if match is not None and match["choice"] == "details" else None


def build_confirmation_card(
    prompt: ConfirmationPrompt,
    *,
    state: ConfirmationCardState,
    token: str | None = None,
    answered_by_platform_user_id: str | None = None,
    allow_always: bool = False,
    how: ConfirmationHow | None = None,
    direct: bool = False,
) -> ConfirmationCard:
    """Build the card for ``prompt`` in ``state``.

    ``token`` is required only while pending, when its buttons can be used.
    Answered and retired cards cannot carry live buttons. ``direct`` is a direct
    message, where one person is the whole audience: no card names them.
    """
    if (token is not None) != (state == "pending"):
        raise ValueError("token belongs to state='pending' only")
    if allow_always and state != "pending":
        raise ValueError("Always allow belongs to state='pending' only")
    if how is not None and (
        state not in {"approved", "denied"} or not answered_by_platform_user_id
    ):
        raise ValueError("answer attribution requires a settled card and an actor")
    if state == "pending":
        headline = prompt.title
        body = None
        may = "answer" if prompt.buttons else "approve or deny"
        footer = (
            "Expires {expires}" if direct else f"Only {{requester}} can {may}\nExpires {{expires}}"
        )
    else:
        headline = (
            NOT_ANSWERED_HEADLINE if direct and state == "expired" else _headline(prompt, state)
        )
        body = _body(prompt, state)
        footer = _settled_footer(prompt, state, how, direct)
    return ConfirmationCard(
        state=state,
        headline=headline,
        body=body,
        consequence=prompt.consequence if state == "pending" else None,
        detail_lines=prompt.detail_lines if state == "pending" else (),
        footer=footer,
        token=token,
        allow_always=allow_always,
        answered_by_platform_user_id=answered_by_platform_user_id if how is not None else None,
        asked_by=prompt.asked_by,
    )


def _settled_footer(
    prompt: ConfirmationPrompt,
    state: ConfirmationCardState,
    how: ConfirmationHow | None,
    direct: bool,
) -> str | None:
    declined = state == "denied" and prompt.buttons is not None
    if direct:
        if state == "expired":
            return NOT_ANSWERED_FOOTER
        # The headline already says Approved or Denied, and nobody else could have.
        return DIRECT_ALWAYS_FOOTER if how in {"always", "channel"} else None
    if how is None:
        return (
            "by {requester}"
            if state in {"approved", "denied"}
            else ENDED_UNANSWERED_FOOTER
            if state == "expired"
            else None
        )
    if state == "denied":
        return "by {actor}" if declined else "Denied by {actor}"
    if how == "always":
        return "Always allowed by {actor}"
    if how == "channel":
        return "Always allowed in this channel by {actor}"
    return "Approved once by {actor}"


def _headline(prompt: ConfirmationPrompt, state: ConfirmationCardState) -> str:
    declined = state == "denied" and prompt.buttons is not None
    return prompt.answers[1] if declined else state.capitalize()


def _body(prompt: ConfirmationPrompt, state: ConfirmationCardState) -> str:
    return (
        prompt.action or prompt.title.removesuffix("?")
        if state == "approved"
        else prompt.denied_action or f"{prompt.title.removesuffix('?')} not completed"
    )


def _slack_expires(expires_at: datetime) -> str:
    unix = int(expires_at.timestamp())
    fallback = datetime.fromtimestamp(unix, UTC).strftime("%H:%M")
    return f"at <!date^{unix}^{{time}}|{fallback} UTC>"


def build_confirmation_blocks(
    card: ConfirmationCard, *, prompt: ConfirmationPrompt
) -> list[dict[str, Any]]:
    """Render the shared card as Slack Block Kit, with buttons only while pending.

    The two pending footer facts occupy separate lines in one context element.
    Details are sent privately by the Slack adapter when clicked.
    """
    blocks: list[dict[str, Any]] = [
        {"type": "header", "text": {"type": "plain_text", "text": card.headline[:150]}},
    ]
    if line := asked_by_line(card.asked_by):
        blocks.append({"type": "context", "elements": [{"type": "plain_text", "text": line}]})
    if card.body:
        blocks.append({"type": "section", "text": {"type": "plain_text", "text": card.body}})
    if card.consequence:
        blocks.append({"type": "section", "text": {"type": "plain_text", "text": card.consequence}})
    if card.token is not None:
        blocks.append({"type": "divider"})
        yes, no = prompt.answers
        buttons = [
            {
                "type": "button",
                "text": {"type": "plain_text", "text": yes},
                "style": "primary",
                "action_id": confirmation_custom_id(card.token, "approve"),
                "value": card.token,
            },
            {
                "type": "button",
                "text": {"type": "plain_text", "text": no},
                **({} if prompt.buttons else {"style": "danger"}),
                "action_id": confirmation_custom_id(card.token, "deny"),
                "value": card.token,
            },
        ]
        if card.allow_always:
            buttons.append(
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Always allow"},
                    "action_id": confirmation_custom_id(card.token, "always"),
                    "value": card.token,
                }
            )
        if prompt.buttons is None:
            buttons.append(
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Details"},
                    "action_id": confirmation_custom_id(card.token, "details"),
                    "value": card.token,
                }
            )
        blocks.append({"type": "actions", "elements": buttons})
    if card.footer is not None:
        footer = card.footer.format(
            requester=f"<@{prompt.requester_platform_user_id}>",
            actor=f"<@{card.answered_by_platform_user_id}>",
            expires=_slack_expires(prompt.expires_at),
        )
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": footer}]})
    return blocks


def confirmation_card_text(card: ConfirmationCard) -> str:
    """Plain-text fallback with one card fact per line and no private details."""
    return "\n".join(
        part
        for part in (card.headline, asked_by_line(card.asked_by), card.body, card.consequence)
        if part
    )
