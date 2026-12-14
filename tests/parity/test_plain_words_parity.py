"""The same plain words on Discord, Slack and Teams, a blank line between lines.

Each adapter keeps its own copy of these refusals (none may import another),
so this is the guard that they stay word for word the same.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import MagicMock

from daimon.adapters.discord import credential_modals as discord_modals
from daimon.adapters.discord.agent_setup import add_skill as discord_add_skill
from daimon.adapters.discord.agent_setup import authz as discord_authz
from daimon.adapters.discord.agent_setup.mcp_access import CODING_TOOLS_REFUSAL
from daimon.adapters.slack import agent_policy as slack_policy
from daimon.adapters.slack import credential_forms as slack_forms
from daimon.adapters.slack.agent_setup.coding_tools import NEEDS_ADMIN_MESSAGE
from daimon.adapters.teams import add_skill as teams_add_skill
from daimon.adapters.teams import credential_requests as teams_requests
from daimon.adapters.teams import setup_panel as teams_setup
from daimon.core.continuity.messages import (
    YOU_CHOOSE,
    ConfigurationChange,
    render_change_confirmation,
)
from daimon.core.credential_requests import CredentialRequestKind
from daimon.core.credential_submit import FormAsk
from daimon.core.posted_controls import card_for_request
from daimon.core.stores.domain import CredentialRequestRow

STARTING = (
    "You can't change a starting agent.\n\n"
    "Ask me to make you a new agent, or ask an admin to copy this one."
)
SHARED = (
    "Changing this agent's keys or connections needs its owner or an admin, "
    "and connecting a repo needs an admin.\n\n"
    "Ask me to draft a request for an admin, or to make you a new agent."
)
SHARED_SKILLS = (
    "Adding skills from a repo needs an admin.\n\n"
    "Ask me to draft a request for an admin, or to make you a new agent."
)
CODING_TOOLS = (
    "Only an admin or this agent's owner can make a coding key.\n\n"
    'Ask one of them to open this agent\'s Details and press "Use from your coding tools".'
)
#: Teams has no owner coding keys yet, so its panel names only an admin.
TEAMS_CODING_TOOLS = (
    "Only an admin can make a coding key here.\n\n"
    'Ask an admin to open this agent\'s Details and press "Use from your coding tools".'
)


def test_starting_agent_refusal_is_the_same_everywhere() -> None:
    assert {
        slack_policy.MANAGED_AGENT_MESSAGE,
        discord_authz._SYSTEM_AGENT_MESSAGE,  # pyright: ignore[reportPrivateUsage]
        discord_add_skill.BUILT_IN_MESSAGE,
        teams_add_skill.BUILT_IN,
    } == {STARTING}


def test_shared_agent_refusals_are_the_same_everywhere() -> None:
    assert {
        slack_policy.SHARED_AGENT_MESSAGE,
        discord_authz._SHARED_AGENT_MESSAGE,  # pyright: ignore[reportPrivateUsage]
        teams_requests._SHARED_AGENT,  # pyright: ignore[reportPrivateUsage]
    } == {SHARED}
    assert {
        slack_policy.SHARED_AGENT_SKILLS_MESSAGE,
        teams_requests._SHARED_AGENT_SKILLS,  # pyright: ignore[reportPrivateUsage]
    } == {SHARED_SKILLS}


def test_coding_tools_refusal_is_the_same_everywhere() -> None:
    assert {CODING_TOOLS_REFUSAL, NEEDS_ADMIN_MESSAGE} == {CODING_TOOLS}
    assert teams_setup.NEEDS_ADMIN == TEAMS_CODING_TOOLS


def _key_request(kind: str) -> CredentialRequestRow:
    now = datetime(2030, 1, 1, tzinfo=UTC)
    return CredentialRequestRow(
        token="t" * 43,
        kind=kind,
        tenant_id=uuid.UUID(int=0),
        agent_id=uuid.UUID(int=1),
        account_id=uuid.UUID(int=2),
        target="SERVICE_API_KEY" if kind == "env" else ".env",
        mcp_server_url=None,
        requester_platform_user_id="person-1",
        channel_id="room-1",
        idempotency_key=uuid.UUID(int=4),
        target_name="helper",
        responder_name="Daimon",
        created_at=now,
        expires_at=now + timedelta(minutes=30),
        used_at=None,
    )


def _discord_form_text(row: CredentialRequestRow, audience: str | None) -> str:
    from daimon.adapters.discord.credential_modals import EnvCredentialModal, EnvFileModal

    modal = EnvCredentialModal if row.kind == "env" else EnvFileModal
    built = modal(runtime=MagicMock(), request_row=row, audience=audience)
    return "\n".join(str(getattr(item, "content", "")) for item in built.children)


def _slack_form_text(row: CredentialRequestRow, audience: str | None) -> str:
    from daimon.adapters.slack.credential_forms import build_credential_modal

    view = build_credential_modal(
        kind=cast("CredentialRequestKind", row.kind),
        token=row.token,
        channel_id="room-1",
        message_ts="1.0",
        target=row.target,
        agent_name="helper",
        audience=audience,
    )
    return json.dumps(view["blocks"])


def _teams_form_text(row: CredentialRequestRow, audience: str | None) -> str:
    return json.dumps(
        teams_requests.credential_form(row, ask=FormAsk(audience=audience)).model_dump()
    )


def _web_card_text(row: CredentialRequestRow, audience: str | None) -> str:
    from daimon.adapters.web.credential_cards import card_for

    return card_for(row, ask=FormAsk(audience=audience)).fact


def _posted_card_text(row: CredentialRequestRow, audience: str | None) -> str:
    return " ".join(card_for_request(row, state="requested", audience=audience).facts)


def _receipt_text(row: CredentialRequestRow, audience: str | None) -> str:
    kind = "key" if row.kind == "env" else "keys_bulk"
    change = ConfigurationChange(
        target_name="helper",
        kind=kind,
        availability="saved",
        detail=row.target if kind == "key" else None,
        count=None if kind == "key" else 2,
        audience=audience,
    )
    return render_change_confirmation(change)


#: Every place a person reads who can use a key a form saves: the card, each chat app's
#: form, the web card, and the receipt. `.env` forms are by file, which the web chat lacks.
KEY_AUDIENCE_SURFACES = {
    "posted card": (_posted_card_text, ("env", "env_file")),
    "Discord form": (_discord_form_text, ("env", "env_file")),
    "Slack form": (_slack_form_text, ("env", "env_file")),
    "Teams form": (_teams_form_text, ("env", "env_file")),
    "web card": (_web_card_text, ("env",)),
    "receipt": (_receipt_text, ("env", "env_file")),
}


def test_who_can_use_a_key_reads_the_same_everywhere() -> None:
    """Spaces On, every card, form and receipt names who can use a key in the words "Who can
    use this key" shows for that Space, and the choice has one name on every chat app.
    Below On they keep saying anyone using the agent can use it."""
    assert {
        discord_modals.WHO_CAN_USE,
        slack_forms.WHO_CAN_USE,
        teams_requests.WHO_CAN_USE,
    } == {"Who can use this key"}
    for name, (text_of, kinds) in KEY_AUDIENCE_SURFACES.items():
        for kind in kinds:
            row = _key_request(kind)
            for audience, said in (
                ("People in core", "People in core can use"),
                ("Everyone on the team", "Everyone on the team can use"),
                (YOU_CHOOSE, "You choose who can use"),
            ):
                text = text_of(row, audience)
                assert said in text and "nyone" not in text, (name, kind, audience, text)
