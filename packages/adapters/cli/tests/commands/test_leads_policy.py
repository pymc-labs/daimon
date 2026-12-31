"""`daimon leads policy`: options merge into the stored policy; `--clear` stands alone."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands import leads
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    IntakeConfig,
    IntakePolicy,
    IntakeRoute,
    LeadSource,
    LeadSourceKind,
)
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.lead_named_holds import Outcome, claim, settle
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from typer.testing import CliRunner


class _Store:
    stored = IntakePolicy()

    def __init__(self, *_: Any) -> None:
        pass

    async def policy(self) -> IntakePolicy:
        return _Store.stored

    async def update_policy(self, change: Callable[[IntakePolicy], IntakePolicy]) -> IntakePolicy:
        _Store.stored = change(_Store.stored)
        return _Store.stored


@pytest.fixture(autouse=True)
def _offline(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    context: dict[str, Any] = {"sessions": None}

    @asynccontextmanager
    async def runtime(_: object) -> AsyncIterator[Any]:
        class Runtime:
            sessionmaker = context["sessions"]

        yield Runtime()

    class Settings:
        class crypto:
            keys = ()

    monkeypatch.setattr(leads, "load_settings", lambda: Settings)
    monkeypatch.setattr(leads, "build_runtime", runtime)
    monkeypatch.setattr(leads, "IntakeStore", _Store)
    monkeypatch.setattr(leads, "build_multifernet", lambda _keys: None)
    _Store.stored = IntakePolicy()
    return context


def test_options_merge_and_clear_stands_alone() -> None:
    tenant = str(uuid.uuid4())
    run = CliRunner().invoke
    assert run(leads.leads_app, ["policy", tenant, "--inbox-sender", "github.com"]).exit_code == 0
    shown = run(leads.leads_app, ["policy", tenant, "--deals-from-posts", "--owner", "400"])
    assert _Store.stored == IntakePolicy(
        inbox_senders=("@github.com",), deals_from_posts=True, owner_user_ids=("400",)
    )
    assert "Told: 400" in shown.output
    assert "Kept in the inbox: @github.com" in shown.output
    assert "made by another tool for each post" in shown.output
    refused = run(leads.leads_app, ["policy", tenant, "--clear", "--own-deals"])
    assert refused.exit_code == 2 and _Store.stored.deals_from_posts
    run(leads.leads_app, ["policy", tenant, "--route", "course=77:500"])
    run(leads.leads_app, ["policy", tenant, "--route", "course=78"])
    assert _Store.stored.routes == (IntakeRoute(name="course", channel_id="78"),), "replaced"
    shown = run(leads.leads_app, ["policy", tenant, "--route", "agentic=79:500"])
    assert "Route agentic: channel 79, tags 500" in shown.output
    run(leads.leads_app, ["policy", tenant, "--no-route", "agentic"])
    assert [r.name for r in _Store.stored.routes] == ["course"]
    bad = run(leads.leads_app, ["policy", tenant, "--route", "course"])
    assert bad.exit_code == 2 and "NAME=CHANNEL_ID" in bad.output
    assert run(leads.leads_app, ["policy", tenant, "--clear"]).exit_code == 0
    assert _Store.stored == IntakePolicy()


def test_held_owners_can_be_set_displayed_preserved_and_cleared() -> None:
    tenant = str(uuid.uuid4())
    run = CliRunner().invoke
    args = ["policy", tenant]
    added = run(leads.leads_app, [*args, "--held-owner", "legal=42,43"])
    assert added.exit_code == 0, added.output
    assert "Held legal: 42, 43" in added.output
    for extra in (
        [],
        ["--owner", "400", "--inbox-sender", "github.com", "--deals-from-posts"],
        ["--route", "course=77"],
        ["--no-route", "course", "--own-deals"],
    ):
        shown = run(leads.leads_app, [*args, *extra])
        assert shown.exit_code == 0, shown.output
        assert "Held legal: 42, 43" in shown.output
        assert _Store.stored.model_dump()["held_user_ids"] == {"legal": ("42", "43")}
    repeated = run(leads.leads_app, [*args, "--held-owner", "legal=42", "--held-owner", "legal=43"])
    assert repeated.exit_code == 2, repeated.output
    assert "Give each kind once: legal=ID,ID names several people." in repeated.output
    assert _Store.stored.held_user_ids == {"legal": ("42", "43")}
    for bad_id in ("0", "042", "٤٢", "18446744073709551616", "42,,43", "abc"):
        refused = run(leads.leads_app, [*args, "--held-owner", f"legal={bad_id}", "--owner", "500"])
        assert refused.exit_code == 2, refused.output
        assert "Use valid Discord user IDs for held mail recipients." in refused.output
        assert _Store.stored.model_dump()["held_user_ids"] == {"legal": ("42", "43")}
        assert _Store.stored.owner_user_ids == ("400",)
    cleared = run(leads.leads_app, [*args, "--held-owner", "legal="])
    assert cleared.exit_code == 0, cleared.output
    assert "Held legal: the usual recipients" in cleared.output
    assert _Store.stored.model_dump()["held_user_ids"] == {}


@pytest.mark.parametrize("first", ["owner", "held-owner"])
def test_policy_keeps_both_kinds_of_recipients(first: str) -> None:
    tenant = str(uuid.uuid4())
    run = CliRunner().invoke
    options = {
        "owner": ["--owner", "400"],
        "held-owner": ["--held-owner", "legal=42"],
    }
    second = "held-owner" if first == "owner" else "owner"
    for option in (first, second):
        result = run(leads.leads_app, ["policy", tenant, *options[option]])
        assert result.exit_code == 0, result.output
    assert _Store.stored.owner_user_ids == ("400",)
    assert _Store.stored.held_user_ids == {"legal": ("42",)}


def test_failed_delivery_command_prints_populated_and_empty_lists(
    db_nullpool_engine: AsyncEngine, db_clean: None, _offline: dict[str, Any]
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    _offline["sessions"] = sessions

    async def arrange() -> tuple[uuid.UUID, uuid.UUID, datetime]:
        async with sessions() as session, session.begin():
            tenant = await make_tenant(session)
            empty = await make_tenant(session)
        fernet = build_multifernet((Fernet.generate_key().decode(),))
        store = IntakeStore(sessions, fernet, tenant.id)
        config = IntakeConfig(
            agent_id=uuid.uuid4(),
            mode="active",
            guild_id="1",
            channel_id="2",
            gmail_mailbox="owner@example.test",
            source_connection_id="gmail-1",
            crm_connection_id="crm-1",
            portal_id="3",
            recipients=("sales@example.test",),
            notifier_user_ids=("8",),
            reconciliation_start=datetime.now(UTC),
        )
        await store.configure(config, {"hubspot_access_token": "synthetic"})
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="private-message-id"
        )
        await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
        await store.capture_named_hold(config, source, "legal")
        now = datetime.now(UTC)
        item = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
        assert item is not None
        await settle(sessions, item, Outcome.REFUSED, "Recipient is unavailable", now)
        return tenant.id, empty.id, now

    tenant_id, empty_id, at = asyncio.run(arrange())
    run = CliRunner().invoke
    populated = run(leads.leads_app, ["held-issues", str(tenant_id)])
    assert populated.exit_code == 0, populated.output
    assert populated.output.strip() == (f"legal | {at.isoformat()} | 8 | Recipient is unavailable")
    assert "private-message-id" not in populated.output
    assert "owner@example.test" not in populated.output
    empty = run(leads.leads_app, ["held-issues", str(empty_id)])
    assert empty.exit_code == 0, empty.output
    assert empty.output.strip() == "No failed private deliveries."
