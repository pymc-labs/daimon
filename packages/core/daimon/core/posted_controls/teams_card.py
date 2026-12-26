"""Adaptive Card rendering of a `PostedCard`, for Microsoft Teams.

In core beside `slack_blocks` for the same reason: the MCP process posts the
first card and the Teams adapter edits it, and neither may import the other.
Plain JSON dicts, exactly as the Bot Framework takes them.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final

from daimon.core.credential_requests import build_button_value, read_button_value
from daimon.core.posted_controls.cards import (
    BOX_LIMIT,
    ENV_FILE_KEPT_LINE,
    PostedCard,
    card_for_request,
)

__all__ = [
    "ADAPTIVE_CARD_TYPE",
    "BOX_FIELD",
    "CONTROL_VERB",
    "CREDENTIAL_DIALOG",
    "build_adaptive_card",
    "card_for_request",
    "teams_wording",
]

ADAPTIVE_CARD_TYPE: Final[str] = "application/vnd.microsoft.card.adaptive"
#: `dialog_id` of the private form the card's button opens through `task/fetch`.
CREDENTIAL_DIALOG: Final[str] = "credential_request"
#: `Action.Execute` verb of a call or switch card's buttons; `custom_id` names the press.
CONTROL_VERB: Final[str] = "posted_control"
#: The submitted field that carries what was typed in a card's box (`PostedCard.box`).
BOX_FIELD: Final[str] = "box"
_CONTROL_KINDS: Final[frozenset[str]] = frozenset({"call", "switch", "workflow"})
# The poster knows the requester's Entra id, not their name, so the footer
# names the role; only the requester can open the form either way.
_REQUESTER: Final[str] = "the person who asked"


# A dialog has no file input, so on Teams a `.env` file is pasted, not uploaded.
_PASTED: Final[dict[str, str]] = {
    "🔐 Upload it privately": "🔐 Paste it privately",
}
_PASTED_KEPT_LINE: Final[str] = "We save the keys, not what you pasted."


def teams_wording(card: PostedCard) -> PostedCard:
    """The card as Teams words it.

    A TextBlock shows backticks literally, so a key's name loses them. An
    `env_file` request takes a paste, so the file it keeps nothing of is
    what you pasted.
    """
    if card.kind == "env":
        return card.model_copy(update={"headline": card.headline.replace("`", "")})
    if card.kind != "env_file":
        return card
    buttons = tuple(
        b.model_copy(update={"label": _PASTED.get(b.label, b.label)}) for b in card.buttons
    )
    facts = tuple(fact.replace(ENV_FILE_KEPT_LINE, _PASTED_KEPT_LINE) for fact in card.facts)
    return card.model_copy(update={"buttons": buttons, "facts": facts})


def _text(text: str, **style: object) -> dict[str, object]:
    return {"type": "TextBlock", "text": text, "wrap": True, **style}


def _box(label: str) -> dict[str, object]:
    """`PostedCard.box`: optional, sent with each press as `BOX_FIELD`."""
    return {
        "type": "Input.Text",
        "id": BOX_FIELD,
        "label": label,
        "isMultiline": True,
        "maxLength": BOX_LIMIT,
    }


def _expires(expires_at_unix: int) -> str:
    """Teams renders `{{TIME(...)}}` in the reader's own time zone."""
    stamp = datetime.fromtimestamp(expires_at_unix, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{{{{TIME({stamp})}}}}"


def _footer(card: PostedCard) -> str | None:
    if card.footer is None or card.expires_at_unix is None:
        return card.footer
    return card.footer.format(requester=_REQUESTER, expires=_expires(card.expires_at_unix))


def build_adaptive_card(card: PostedCard, *, token: str | None = None) -> dict[str, object]:
    """Render one posted card; `token` rides in the form button's `task/fetch` data, with the
    choice the button is.

    The token is the opaque request handle, never a secret value, and is
    required whenever the card has a form button (only the `requested` state).
    """
    card = teams_wording(card)
    body: list[dict[str, object]] = [_text(card.headline, weight="Bolder")]
    # Title, body, buttons and footer each sit apart, a blank line's gap between.
    body += [_text(fact, isSubtle=True, spacing="Medium") for fact in card.facts]
    actions: list[dict[str, object]] = []
    for button in card.buttons:
        if button.url is not None:
            actions.append({"type": "Action.OpenUrl", "title": button.label, "url": button.url})
            continue
        in_place = card.kind in _CONTROL_KINDS or button.in_place
        if in_place and button.custom_id is not None:
            execute: dict[str, object] = {
                "type": "Action.Execute",
                "title": button.label,
                "verb": CONTROL_VERB,
                "data": {"action": CONTROL_VERB, "custom_id": button.custom_id},
            }
            if button.style == "primary":
                execute["style"] = "positive"
            actions.append(execute)
            continue
        if token is None:
            raise ValueError("a card with a private-form button needs its token")
        _, choice = read_button_value(button.custom_id or "")
        data = {
            "msteams": {"type": "task/fetch"},
            "dialog_id": CREDENTIAL_DIALOG,
            "token": build_button_value(token, choice),
        }
        actions.append({"type": "Action.Submit", "title": button.label, "data": data})
    if card.box is not None:
        body.append(_box(card.box))
    if actions:
        body.append({"type": "ActionSet", "actions": actions, "spacing": "Medium"})
    footer = _footer(card)
    if footer is not None:
        body.append(_text(footer, isSubtle=True, size="Small", spacing="Medium"))
    return {"type": "AdaptiveCard", "version": "1.5", "fallbackText": card.headline, "body": body}
