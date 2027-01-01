"""A private job's list and its proof: what it may use, and when it reads as its owner."""

from __future__ import annotations

import inspect
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.door_selection import PERSONAL_GOOGLE_READS, PERSONAL_GOOGLE_TOOLS, tool_fit
from daimon.core.mcp_identity import routine_revision
from daimon.core.ops_catalog import reason_label
from daimon.core.private_job import ONLY_TO_OWNER, attached_reads, private_tools, tools_digest
from daimon.core.private_job_words import (
    SHARED_JOB_HINT,
    SHARED_JOB_ROOMS_HINT,
    private_destination_refusal,
)
from daimon.core.provider_switch_rules import shared_job_hint
from daimon.core.routine_approval import private_run, revision_now
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import get_routine, update_routine
from daimon.core.tool_safety import CARDED_TOOLS, ToolCall
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.unattended_capabilities import capability_posture
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from daimon.testing.shared_helpers import door_settings
from mux.contracts.ids import Provider
from sqlalchemy.ext.asyncio import AsyncSession

OWNER = "42"
_NOW = datetime(2026, 1, 1, tzinfo=UTC)


_OWN_GOOGLE = [
    [t, "read" if t in PERSONAL_GOOGLE_READS or t == "google_file_facts" else "write"]
    for t in sorted(PERSONAL_GOOGLE_TOOLS)
]


def test_shared_job_hint_promises_only_the_private_reads() -> None:
    assert "mail, calendar, tasks" in SHARED_JOB_HINT
    assert "named document outlines, sheets and slide outlines" in SHARED_JOB_HINT
    assert "closed rooms" in SHARED_JOB_HINT
    assert "read what you can read" not in SHARED_JOB_HINT
    assert "Drive" not in SHARED_JOB_HINT


@pytest.mark.parametrize(
    ("provider", "features", "rooms", "told"),
    [
        (None, {"provider_private_jobs": "on"}, True, SHARED_JOB_HINT),
        ("anthropic", {"provider_private_jobs": "on"}, False, SHARED_JOB_HINT),
        ("gemini", {}, True, SHARED_JOB_HINT),
        ("gemini", {"provider_private_jobs": "on"}, True, SHARED_JOB_ROOMS_HINT),
        ("gemini", {"provider_private_jobs": "on"}, False, None),
        ("gemini", {"provider_private_jobs": "on", "host_call_gate": "off"}, True, None),
        ("openai", {"provider_private_jobs": "on"}, True, None),
    ],
)
def test_a_shared_job_is_told_of_a_private_one_where_that_opens_the_read(
    provider: Provider | None, features: dict[str, str], rooms: bool, told: str | None
) -> None:
    settings = bare_settings().model_copy(update={"features": features})
    assert shared_job_hint(provider, settings, rooms=rooms) == told
    assert SHARED_JOB_ROOMS_HINT == (
        "This shared job can message other people, so it cannot read closed rooms. "
        "Say 'make it a private job' to let it read those and report only to you."
    )


def test_private_run_refusals_have_plain_panel_words() -> None:
    assert reason_label("private_job_reports_elsewhere") == "Private job reports to another room"
    assert reason_label("private_job_agent_elsewhere") == "Private job needs a different agent"
    assert private_destination_refusal("123456789012345678").endswith("another room.")
    assert private_destination_refusal("C0123456789").endswith("another room.")
    assert private_destination_refusal("19:abc@thread.tacv2").endswith("another room.")
    assert private_destination_refusal("C01234:1700.001").endswith("another room.")
    assert private_destination_refusal("raw-room-id").endswith("another room.")
    assert list(inspect.signature(private_destination_refusal).parameters) == ["destination_id"]
    assert private_destination_refusal(None) == (
        "A private job reports to your private chat; this one has no delivery set yet."
    )


def attached_settings(name: str = "records") -> Settings:
    """One attached server that declares a read, a write and a person's own Google tools."""
    found = door_settings(name)
    [door] = found.mcp_identity.doors
    entry = door.model_dump(mode="json")
    entry["channel_scoped"] = False
    entry["door"]["tools"] = [["summary", "read"], ["revise", "write"], *_OWN_GOOGLE]
    writes = [name for name, kind in entry["door"]["tools"] if kind == "write"]
    entry["door"]["from_apps"] = dict.fromkeys(writes, "chat_only") | {
        "google_file_facts": "facts",
        "google_doc_outline": "file",
    }
    entry["door"]["personal_claims"] = True
    identity = McpIdentitySettings.model_validate({"servers": [entry]})
    return found.model_copy(update={"mcp_identity": identity})


def _row(**fields: Any) -> RoutineRow:
    known: dict[str, Any] = {
        "id": uuid.UUID(int=1), "tenant_id": uuid.UUID(int=2), "created_by_user_id": OWNER,
        "agent_id": "agent_a", "agent_name": "daimon", "cron_expr": "0 9 * * *",
        "timezone": "UTC", "trigger_message": "Sum up my day", "enabled": True,
        "next_fire_at": None, "last_fired_at": None, "last_error": None,
        "last_result_tail": None, "destination_kind": "dm", "destination_id": OWNER,
        "created_at": _NOW, "updated_at": _NOW,
    }  # fmt: skip
    return RoutineRow(**(known | fields))


def test_a_shared_jobs_revision_is_what_it_was_before_private_jobs() -> None:
    """Stored approvals are bound to it. The value was computed before the column existed."""
    shared = routine_revision(_row(), workspace="discord:111")
    assert shared == "895511759bb065044f13497ace9a97a153d3297112dc504cbf0107388c10cbf3"
    assert routine_revision(_row(private=True), workspace="discord:111") != shared


async def test_a_copy_is_shared_unless_private_is_requested(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    original = await new_routine(
        db_session, tenant, created_by_user_id=OWNER, destination_kind="dm", private=True
    )
    copy = await new_routine(
        db_session, tenant, created_by_user_id=OWNER, source_routine_id=original.id
    )
    another = await new_routine(
        db_session, tenant, created_by_user_id=OWNER, destination_kind="dm", private=True
    )
    requested = await new_routine(
        db_session,
        tenant,
        created_by_user_id=OWNER,
        source_routine_id=another.id,
        destination_kind="dm",
        private=True,
    )
    assert original.private and not copy.private
    assert requested.private


async def test_an_owner_transfer_makes_a_private_job_shared(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    original = await new_routine(
        db_session, tenant, created_by_user_id=OWNER, destination_kind="dm", private=True
    )
    changed = await update_routine(
        db_session,
        original.id,
        tenant_id=tenant.id,
        trigger_message="another task",
        edited_by="43",
    )
    assert changed is not None
    assert changed.created_by_user_id == "43"
    assert not changed.private


@pytest.mark.parametrize(
    ("server", "tool"),
    [
        ("daimon-mcp", "send_message"),
        ("daimon-mcp", "create_routine"),
        ("daimon-mcp", "report_routine_problem"),
        ("daimon-mcp", "call_tool"),
        ("daimon-mcp", "make_change"),
        ("slack", "search"),
        (None, "bash"),
        (None, "write"),
        (None, "web_fetch"),
        (None, "web_search"),
    ],
)
async def test_a_call_off_the_list_is_refused_whatever_the_rules_allow(
    server: str | None, tool: str
) -> None:
    async def yes(_call: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=True)

    decide = capability_posture(
        PolicyApproval(decide=yes), allow_builtins=True, step_tools=private_tools(builtins=True)
    ).decide

    def call(server: str | None, tool: str) -> ToolCall:
        return ToolCall(tool_use_id="tu", server_name=server, tool_name=tool, input={})

    said = await decide(call(server, tool))
    assert (said.allow, said.deny_message) == (False, ONLY_TO_OWNER)
    assert (await decide(call("daimon-mcp", "read_channel"))).allow
    assert (await decide(call(None, "grep"))).allow


def test_the_attached_reads_are_the_declared_ones() -> None:
    """Whatever server is attached: its declaration names them, this code never does."""
    settings = attached_settings()
    reads = {"summary"} | PERSONAL_GOOGLE_READS
    assert attached_reads(settings) == {"records": reads}
    assert attached_reads(attached_settings("library")) == {"library": reads}
    assert attached_reads(None) == {}
    assert tools_digest(settings) != tools_digest(None)
    allowed = private_tools(builtins=True).tool_allowlist
    assert allowed is not None and not {t.tool for t in allowed} & set(CARDED_TOOLS)


def test_only_a_proven_run_finds_the_personal_reads_among_its_connections_tools() -> None:
    [door] = attached_settings().mcp_identity.doors
    names = [name for name, _ in door.door.tools]
    proven = {name for name in names if tool_fit(door.door, name, "own_run") == "runs"}
    assert proven == {"summary"} | PERSONAL_GOOGLE_READS
    assert [name for name in names if tool_fit(door.door, name, "run") == "runs"] == ["summary"]


@pytest.mark.parametrize(
    ("case", "proven"),
    [
        ("contained", True),
        ("shared job", False),
        ("no digest", False),
        ("another version's list", False),
        ("edited during the run", False),
        ("made shared during the run", False),
        ("made private during the run", False),
        ("ended", False),
        ("another run", False),
        ("reports to a channel", False),
    ],
)
async def test_only_a_contained_run_of_the_job_as_it_started_reads_as_its_owner(
    db_session: AsyncSession, case: str, proven: bool
) -> None:
    db, settings = db_session, attached_settings()
    tenant = await make_tenant(db, platform="discord", workspace_id="111")
    where = {"destination_kind": "channel", "destination_id": "5"}
    row = await new_routine(
        db, tenant, created_by_user_id=OWNER,
        **(where if case == "reports to a channel" else {"destination_kind": "dm"}),
    )  # fmt: skip

    async def now() -> RoutineRow:
        found = await get_routine(db, row.id, tenant_id=tenant.id)
        assert found is not None
        return found

    later = case == "made private during the run"
    if case != "shared job" and not later:
        await set_routine_private(db, row.id)
    execution = await new_routine_execution(
        db, tenant_id=tenant.id, routine_id=row.id, revision=await revision_now(db, await now()),
        expires_at=datetime.now(UTC) + timedelta(minutes=0 if case == "ended" else 5),
        tools_digest=None
        if case == "no digest"
        else tools_digest(None if case == "another version's list" else settings),
    )  # fmt: skip
    if later:
        await set_routine_private(db, row.id)
    if case == "made shared during the run":
        await set_routine_private(db, row.id, private=False)
    if case == "edited during the run":
        await update_routine(
            db, row.id, tenant_id=tenant.id, trigger_message="Other", edited_by=OWNER
        )
    asked = uuid.uuid4() if case == "another run" else execution
    assert (
        await private_run(
            db,
            settings,
            await now(),
            asked,
            started_private=case not in ("shared job", "made private during the run"),
        )
        is proven
    )
