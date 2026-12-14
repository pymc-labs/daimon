"""The shared credential submit ladder, driven through a fake platform port.

The writes are stubbed: their own suites cover the stores. This pins the
order of card edits, replies and resumes every platform gets.
"""

from __future__ import annotations

import dataclasses
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Unpack, cast

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import credential_flow
from daimon.core.agent_pins import FormPinRefused
from daimon.core.credential_flow import (
    WRITE_FAILED_MESSAGE,
    CardEdit,
    collision_lines,
    spent_outcome,
    submit_env,
    submit_env_file,
)
from daimon.core.credential_submit import EnvSubmitPlan, EnvSubmitResult, FormKeys
from daimon.core.env_file import EnvEntry
from daimon.core.key_saves import KeySaveRefused
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE, CardState
from daimon.core.stores.agent_files import AgentEnvEncryptionRequiredError
from daimon.core.stores.domain import ChatPlatform, CredentialRequestRow

_NOW = datetime(2024, 1, 1, tzinfo=UTC)
_AGENT = cast(BetaManagedAgentsAgent, object())
_KEYS = FormKeys(cast(Any, None), admin=False)
_PLAN = EnvSubmitPlan(
    related_before=frozenset(), shadowed="OLD_KEY", refuse_replacement=False, keys=_KEYS
)
PLATFORMS: tuple[ChatPlatform, ...] = ("discord", "slack", "teams")


def _row(kind: str = "env") -> CredentialRequestRow:
    return CredentialRequestRow(
        token="tok-1",
        kind=kind,
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        target="MY_KEY",
        mcp_server_url=None,
        requester_platform_user_id="user-1",
        channel_id="C1",
        idempotency_key=uuid.uuid4(),
        target_name="helper",
        responder_name="Daimon",
        created_at=_NOW,
        expires_at=_NOW + timedelta(hours=1),
        used_at=_NOW,
    )


class _Port:
    def __init__(self, platform: ChatPlatform) -> None:
        self.platform: ChatPlatform = platform
        self.sessionmaker: Any = None
        self.log_prefix = "test"
        self.replies: list[str] = []
        self.edits: list[tuple[str, dict[str, Any]]] = []
        self.resumed = 0
        self.failed: list[str] = []
        self.verified = False

    def location_verified(self, row: CredentialRequestRow) -> bool:
        return self.verified

    async def reply(self, text: str) -> None:
        self.replies.append(text)

    async def edit_card(
        self, row: CredentialRequestRow, state: CardState, **card: Unpack[CardEdit]
    ) -> None:
        self.edits.append((state, dict(card)))

    async def resume(self, row: CredentialRequestRow) -> None:
        self.resumed += 1

    def write_failed(self, kind: str, err: Exception, **_: object) -> None:
        self.failed.append(kind)


def _stub(monkeypatch: pytest.MonkeyPatch, name: str, result: object) -> None:
    async def fake(*_: object, **__: object) -> object:
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(credential_flow, name, fake)


@pytest.mark.parametrize("platform", PLATFORMS)
@pytest.mark.parametrize("queued", [True, False])
async def test_an_applied_key_walks_the_card_and_resumes_only_queued_work(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform, queued: bool
) -> None:
    _stub(monkeypatch, "apply_env_submit", EnvSubmitResult(consumed=_row(), queued=queued))
    port = _Port(platform)
    await submit_env(port, row=_row(), agent=_AGENT, value="secret", plan=_PLAN)
    assert [state for state, _ in port.edits] == ["received", "applied"]
    assert port.edits[1][1]["outcome"].kind == "key"
    assert port.replies == [], "the card is the receipt"
    assert port.resumed == int(queued)


@pytest.mark.parametrize("platform", PLATFORMS)
@pytest.mark.parametrize(
    ("state", "refusal", "replaces"),
    [("superseded", None, None), ("refused", "replacement_admin_required", "OLD_KEY")],
)
async def test_an_unapplied_key_ends_the_card_and_tells_the_submitter(
    monkeypatch: pytest.MonkeyPatch,
    platform: ChatPlatform,
    state: str,
    refusal: str | None,
    replaces: str | None,
) -> None:
    result = EnvSubmitResult(consumed=_row(), state=cast(Any, state))
    _stub(monkeypatch, "apply_env_submit", result)
    port = _Port(platform)
    await submit_env(port, row=_row(), agent=_AGENT, value="secret", plan=_PLAN)
    assert port.edits == [
        ("received", {"audience": None}),
        (state, {"refusal": refusal, "replaces": replaces}),
    ]
    assert len(port.replies) == 1 and port.resumed == 0


@pytest.mark.parametrize("platform", PLATFORMS)
@pytest.mark.parametrize(
    ("raised", "reply", "failed"),
    [
        (FormPinRefused("pinned elsewhere"), "pinned elsewhere", []),
        (AgentEnvEncryptionRequiredError(), str(AgentEnvEncryptionRequiredError()), []),
        (RuntimeError("secret in the text"), WRITE_FAILED_MESSAGE, ["env"]),
        (None, NO_LONGER_VALID_MESSAGE, []),
        (KeySaveRefused("Nowhere.", "Ask an admin."), "Nowhere. Ask an admin.", []),
    ],
)
async def test_a_key_that_wrote_nothing_only_replies(
    monkeypatch: pytest.MonkeyPatch,
    platform: ChatPlatform,
    raised: Exception | None,
    reply: str,
    failed: list[str],
) -> None:
    _stub(monkeypatch, "apply_env_submit", raised or EnvSubmitResult(consumed=None))
    port = _Port(platform)
    await submit_env(port, row=_row(), agent=_AGENT, value="secret", plan=_PLAN)
    assert port.replies == [reply] and port.edits == [] and port.failed == failed


_ENTRIES = (EnvEntry(name="A_KEY", value="a", line=1), EnvEntry(name="B_KEY", value="b", line=2))


@pytest.mark.parametrize(
    ("platform", "nothing_changed"),
    [
        ("discord", "Take them out of the file, or ask to replace them by name."),
        ("slack", "Ask Daimon to replace a key you already have."),
        ("teams", "Ask Daimon to replace a key you already have."),
    ],
)
async def test_a_file_holding_a_stored_key_saves_nothing(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform, nothing_changed: str
) -> None:
    held = frozenset({"A_KEY"})
    _stub(monkeypatch, "apply_env_file_submit", (_row("env_file"), [_ENTRIES[0]], False, held))
    port = _Port(platform)
    await submit_env_file(port, row=_row("env_file"), agent=_AGENT, entries=_ENTRIES, keys=_KEYS)
    [(state, card)] = port.edits
    assert state == "refused" and card["refusal"] == "env_file_invalid"
    assert card["refusal_lines"][0] == "line 1: A_KEY is already set."
    assert card["refusal_lines"][-1].endswith(nothing_changed)
    assert port.replies[0].startswith("No keys were saved for helper.")
    assert "a" not in card["refusal_lines"][0].split(), "no value reaches the card"
    assert port.resumed == 0


@pytest.mark.parametrize("platform", PLATFORMS)
async def test_a_clean_file_goes_straight_to_applied_and_resumes(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform
) -> None:
    _stub(
        monkeypatch,
        "apply_env_file_submit",
        (_row("env_file"), list[EnvEntry](), True, frozenset[str]()),
    )
    port = _Port(platform)
    await submit_env_file(port, row=_row("env_file"), agent=_AGENT, entries=_ENTRIES, keys=_KEYS)
    [(state, card)] = port.edits
    assert state == "applied" and card["outcome"].count == 2
    assert port.replies == [] and port.resumed == 1


@pytest.mark.parametrize("platform", PLATFORMS)
async def test_a_key_its_space_refuses_is_told_and_spends_no_form(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform
) -> None:
    """Spaces On: a key that cannot go where the form is is the platform's reply, decided
    before anything is spent, for one key and for a .env file."""
    refused = KeySaveRefused("You aren't in a Space.", "Ask an admin to add you to a Space.")
    _stub(monkeypatch, "apply_env_submit", AssertionError("never applied"))
    _stub(monkeypatch, "apply_env_file_submit", refused)
    port = _Port(platform)
    plan = EnvSubmitPlan(frozenset(), None, False, _KEYS, refused)
    await submit_env(port, row=_row(), agent=_AGENT, value="v", plan=plan)
    await submit_env_file(port, row=_row("env_file"), agent=_AGENT, entries=_ENTRIES, keys=_KEYS)
    assert port.replies == [str(refused)] * 2 and port.edits == [] and port.resumed == 0
    choose = KeySaveRefused("Choose who can use this key.", "Pick one.", kind="choose")
    port = _Port(platform)
    await submit_env(
        port, row=_row(), agent=_AGENT, value="v", plan=dataclasses.replace(plan, refused=choose)
    )
    assert port.replies == [
        "Choose who can use this key. Press the button on the card again to choose one."
    ], "a form that offered no choice points at the card's button, which offers one"


@pytest.mark.parametrize("platform", PLATFORMS)
async def test_spaces_on_the_card_and_receipt_say_who_can_use_the_key(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform
) -> None:
    """Spaces On, the saving card and the receipt name the Space the key went into, in the
    words of "Who can use this key"; for one key and for a .env file."""
    space = uuid.uuid4()

    def label(at: uuid.UUID) -> str:
        return "People in core" if at == space else "?"

    here = SimpleNamespace(label=label)
    keys = FormKeys(cast(Any, None), admin=False, found=(cast(Any, here), space))
    _stub(monkeypatch, "apply_env_submit", EnvSubmitResult(consumed=_row()))
    port = _Port(platform)
    await submit_env(
        port, row=_row(), agent=_AGENT, value="v", plan=dataclasses.replace(_PLAN, keys=keys)
    )
    assert port.edits[0] == ("received", {"audience": "People in core"})
    assert port.edits[1][1]["outcome"].audience == "People in core"
    filed = (_row("env_file"), list[EnvEntry](), False, frozenset[str]())
    _stub(monkeypatch, "apply_env_file_submit", filed)
    port = _Port(platform)
    await submit_env_file(port, row=_row("env_file"), agent=_AGENT, entries=_ENTRIES, keys=keys)
    assert port.edits[0][1]["outcome"].audience == "People in core"


def test_collision_lines_name_three_keys_then_count_the_rest() -> None:
    entries = [EnvEntry(name=f"K{n}", value="v", line=n) for n in range(1, 6)]
    lines = collision_lines(entries, frozenset(e.name for e in entries))
    assert lines == (*(f"line {n}: K{n} is already set." for n in (1, 2, 3)), "…and 2 more.")


@pytest.mark.parametrize(
    ("reason", "outcome"),
    [
        ("token_rejected", "token_rejected"),
        ("mcp_permission_required", "policy_refused"),
        ("target_unavailable", "write_failed"),
        ("address_reserved", "policy_refused"),
    ],
)
def test_spent_outcome_records_why_nothing_was_written(reason: Any, outcome: str) -> None:
    assert spent_outcome(reason) == outcome


@pytest.mark.parametrize("verified", [True, False])
async def test_every_submit_hands_the_ports_location_check_to_the_pin_rule(
    monkeypatch: pytest.MonkeyPatch, verified: bool
) -> None:
    seen: list[object] = []

    async def fake(*_: object, **kwargs: object) -> object:
        seen.append(kwargs["location_verified"])
        raise FormPinRefused("stop")

    for name in ("apply_env_submit", "apply_env_file_submit", "consume_credential_submit"):
        monkeypatch.setattr(credential_flow, name, fake)
    port = _Port("discord")
    port.verified = verified
    row = _row()
    await submit_env(port, row=row, agent=_AGENT, value="v", plan=_PLAN)
    await submit_env_file(port, row=row, agent=_AGENT, entries=(), keys=_KEYS)
    await credential_flow.submit_mcp(
        port,
        row=row,
        agent=_AGENT,
        value="v",
        connect=cast(Any, None),
        config=cast(Any, None),
        now=_NOW,
    )
    assert seen == [verified] * 3


@pytest.mark.parametrize("platform", PLATFORMS)
async def test_a_server_at_an_address_kept_for_integrations_is_refused_before_anything(
    monkeypatch: pytest.MonkeyPatch, platform: ChatPlatform
) -> None:
    """A token for a server whose address is kept for Daimon's built-in integrations is
    refused before the server is asked or attached and before anything is saved: the card
    says why in one line and what to do in the next, with no retry and no reply beside."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from daimon.core.mcp_attach import McpConnectDecision
    from daimon.core.posted_controls import cards

    row = _row("mcp").model_copy(
        update={"target": "notion", "mcp_server_url": " DAIMON:integration/notion"}
    )
    _stub(monkeypatch, "consume_credential_submit", row)
    attempt = SimpleNamespace(retry_allowed=True)

    @asynccontextmanager
    async def guard(*_: object, **__: object) -> Any:
        yield attempt

    refused: list[str] = []

    async def refuse(_port: object, _row: object, reason: str) -> None:
        refused.append(reason)

    def never(*_: object, **__: object) -> Any:
        raise AssertionError("nothing is asked, attached or saved")

    monkeypatch.setattr(credential_flow, "guard_credential_save", guard)
    monkeypatch.setattr(credential_flow, "refuse_spent", refuse)
    monkeypatch.setattr(credential_flow, "check_token", never)
    monkeypatch.setattr(credential_flow, "write_mcp_submit", never)
    port = _Port(platform)
    await credential_flow.submit_mcp(
        port,
        row=row,
        agent=_AGENT,
        value="token",
        connect=McpConnectDecision(replaces=False, replace_allowed=False),
        config=cast(Any, None),
        now=_NOW,
    )
    assert (refused, attempt.retry_allowed, port.replies) == (["address_reserved"], False, [])
    lines = cards._refusal_content(  # pyright: ignore[reportPrivateUsage]
        "address_reserved",
        agent_name="helper",
        responder_name="Daimon",
        target="notion",
        repo_display="notion",
        refusal_lines=(),
    )
    assert lines == (
        "🛡️ notion was not connected to helper.",
        "Its address is one Daimon keeps for its built-in integrations. Nothing was saved.",
        "Ask Daimon to connect notion again with the server's own address.",
    )
