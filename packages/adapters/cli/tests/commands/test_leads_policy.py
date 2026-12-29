"""`daimon leads policy`: options merge into the stored policy; `--clear` stands alone."""

from __future__ import annotations

import inspect
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from daimon.adapters.cli.commands import leads
from daimon.core.lead_intake import IntakePolicy, IntakeRoute
from typer.testing import CliRunner


class _Store:
    stored = IntakePolicy()

    def __init__(self, *_: Any) -> None:
        pass

    async def policy(self) -> IntakePolicy:
        return _Store.stored

    async def set_policy(self, policy: IntakePolicy) -> None:
        _Store.stored = policy


@pytest.fixture(autouse=True)
def _offline(monkeypatch: pytest.MonkeyPatch) -> None:
    @asynccontextmanager
    async def runtime(_: object) -> AsyncIterator[Any]:
        class Runtime:
            sessionmaker = None

        yield Runtime()

    class Settings:
        class crypto:
            keys = ()

    monkeypatch.setattr(leads, "load_settings", lambda: Settings)
    monkeypatch.setattr(leads, "build_runtime", runtime)
    monkeypatch.setattr(leads, "IntakeStore", _Store)
    monkeypatch.setattr(leads, "build_multifernet", lambda _keys: None)
    _Store.stored = IntakePolicy()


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


def test_failed_delivery_command_uses_the_policy_operator_route_and_fixed_fields() -> None:
    policy_source = inspect.getsource(leads.policy)
    issue_source = inspect.getsource(leads.held_issues)
    for boundary in ("load_settings()", "build_runtime(settings)"):
        assert boundary in policy_source and boundary in issue_source
    at = datetime(2026, 12, 29, tzinfo=UTC)
    printed = leads._held_issue_line(  # pyright: ignore[reportPrivateUsage]
        "legal", at, "8", "Recipient is unavailable"
    )
    assert printed == "legal | 2026-12-29T00:00:00+00:00 | 8 | Recipient is unavailable"
    assert "mail" not in printed.lower()
