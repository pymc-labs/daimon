"""`daimon run` Typer command."""

from __future__ import annotations

import asyncio
import io
import json
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, cast

import anthropic
import httpx
import pytest
from anthropic.types.beta.sessions.beta_managed_agents_session_end_turn import (
    BetaManagedAgentsSessionEndTurn,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import (
    BetaManagedAgentsSessionStatusIdleEvent,
)
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.run import command as cmd_mod
from daimon.adapters.cli.run.command import run_conversation
from daimon.adapters.cli.tenant import discover_tenant
from daimon.core.config import Settings
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_compat import MemoryMountSnapshot
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.session_memory_records import record_created
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.ceiling import CEILING_MESSAGE
from daimon.core.turn.io import TurnIO
from daimon.core.turn.state import TurnState
from daimon.testing.builders import new_agent_file
from daimon.testing.ma_models import ma_agent
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
    sse_response,
)
from sqlalchemy.ext.asyncio import AsyncSession
from typer.testing import CliRunner

from packages.adapters.cli.tests.run.conftest import (
    RuntimeFactory,
    assert_io_ran,
    cli_principal_count,
)

_run_conversation = partial(run_conversation, session_id="s1", user_message="hello")


def _install_run_turn(
    monkeypatch: pytest.MonkeyPatch,
    *,
    state: TurnState,
    captured: dict[str, Any] | None = None,
) -> None:
    async def fake_run_turn(**kwargs: Any) -> TurnState:
        if captured is not None:
            captured.update(kwargs)
        return state

    monkeypatch.setattr(cmd_mod, "run_turn", fake_run_turn)


async def _assert_bridge(db: AsyncSession, captured: dict[str, Any]) -> None:
    """Before the driver, the command read the database and minted the operator's scope."""
    assert captured["scope"] is not None
    assert captured["scope"].authorization_id == "cli-operator-run"
    assert await cli_principal_count(db) == 1


def _invoke(args: list[str], **kwargs: Any) -> Any:
    runner = CliRunner()
    return runner.invoke(main_mod.app, ["run", *args], **kwargs)


def test_run_missing_session_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cmd_mod, "load_settings", lambda: cast(Settings, object()))
    result = _invoke(["hello"])
    assert result.exit_code == 1
    assert "--session" in result.stderr


def test_run_positional_and_message_flag_conflict_exits_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cmd_mod, "load_settings", lambda: cast(Settings, object()))
    result = _invoke(["hi", "--session", "s1", "--message", "there"])
    assert result.exit_code == 1
    assert "positional OR --message" in result.stderr


def test_run_new_turn_missing_message_exits_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cmd_mod, "load_settings", lambda: cast(Settings, object()))
    result = _invoke(["--session", "s1"])
    assert result.exit_code == 1
    assert "user message" in result.stderr


@pytest.mark.asyncio
async def test_run_exits_0_on_end_turn(
    monkeypatch: pytest.MonkeyPatch,
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
) -> None:
    captured: dict[str, Any] = {}
    _install_run_turn(monkeypatch, state=TurnState(), captured=captured)
    exit_code = await _run_conversation(rt=make_rt())
    assert exit_code == 0
    await _assert_bridge(db_session, captured)


async def test_operator_refuses_a_recorded_store_when_its_switch_is_off(
    make_rt: RuntimeFactory, db_session: AsyncSession
) -> None:
    tenant_id = await discover_tenant(db_session)
    state = FakeSessionsState(ma=FakeMAState())
    agent = ma_agent(id="ag_memory", tenant_id=tenant_id)
    state.ma.agents[agent.id] = agent.model_dump(mode="json")
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    old = await client.beta.sessions.create(
        agent=agent.id,
        environment_id="env_cli",
        metadata={"daimon_tenant": str(tenant_id)},
        resources=[
            {"type": "memory_store", "memory_store_id": "memstore_old", "access": "read_only"}
        ],
    )
    await record_created(
        db_session,
        session_id=old.id,
        tenant_id=tenant_id,
        agent_id=agent.id,
        account_id=None,
        snapshot=MemoryMountSnapshot(shared_store_id="memstore_old"),
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant_id,
        target=FeatureTarget("workspace"),
        key="memory_shared",
        value="off",
        locked=True,
        set_by=None,
        surface="cli",
    )
    await db_session.commit()
    runtime = make_rt(client)
    with pytest.raises(UserFacingError, match="Start a new conversation"):
        await cmd_mod._run_in_runtime(runtime, runtime.settings, old.id, "next")
    assert not state.sent_batches
    await client.close()


async def test_run_with_a_session_snapshot_keeps_its_resources_across_mode_changes(
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
) -> None:
    tenant_id = await discover_tenant(db_session)
    tenant = await get_tenant(db_session, tenant_id)
    assert tenant is not None
    state = FakeSessionsState(ma=FakeMAState())
    resource_writes: list[str] = []
    sessions_handler = make_fake_sessions_handler(state)

    def observe_resources(request: httpx.Request) -> httpx.Response:
        if "/resources" in request.url.path and request.method in {"POST", "DELETE"}:
            resource_writes.append(request.url.path)
        return sessions_handler(request)

    client = build_fake_anthropic(
        combine_handlers(
            observe_resources,
            make_fake_memory_store_handler(),
            make_fake_ma_handler(state.ma),
        )
    )
    agent = await client.beta.agents.create(name="agent_cli", model="claude-sonnet-5")
    mounted_bytes = b"GH_PAT=old-token\n"
    uploaded = await client.beta.files.upload(
        file=(".env", io.BytesIO(mounted_bytes), "text/plain")
    )
    snapshot = await client.beta.sessions.create(
        agent=agent.id,
        environment_id="env_cli",
        resources=[{"type": "file", "file_id": uploaded.id, "mount_path": ".env"}],
    )
    original = tuple(state.resources[snapshot.id])
    await new_agent_file(
        db_session,
        tenant,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
        key="GH_PAT",
        content="secret-value",
    )
    await new_agent_file(
        db_session,
        tenant,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
        key="OTHER",
        content="ordinary",
    )
    await db_session.commit()
    for mode in ("off", "on", "off"):
        await set_feature_value(
            db_session,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
        await db_session.commit()
        assert (
            await run_conversation(
                rt=make_rt(client), session_id=snapshot.id, user_message="hello", snapshot=snapshot
            )
            == 0
        )
        assert tuple(state.resources[snapshot.id]) == original
        assert state.sandbox[snapshot.id]["/mnt/session/uploads/.env"] == mounted_bytes
        assert resource_writes == []
    assert len(state.sent_batches) == 3
    assert all("secret-value" not in str(batch) for _, batch in state.sent_batches)
    assert len(state.resources[snapshot.id]) == 1


@pytest.mark.asyncio
async def test_run_exits_1_on_turn_error(
    monkeypatch: pytest.MonkeyPatch,
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
) -> None:
    captured: dict[str, Any] = {}
    _install_run_turn(
        monkeypatch,
        state=TurnState(error=TurnError(kind="upstream", message="boom")),
        captured=captured,
    )
    exit_code = await _run_conversation(rt=make_rt())
    assert exit_code == 1
    await _assert_bridge(db_session, captured)


@pytest.mark.asyncio
async def test_run_reads_message_from_stdin(
    monkeypatch: pytest.MonkeyPatch,
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
) -> None:
    captured: dict[str, Any] = {}
    _install_run_turn(monkeypatch, state=TurnState(), captured=captured)
    exit_code = await _run_conversation(rt=make_rt(), user_message="hello from stdin")
    assert exit_code == 0
    assert captured["user_message"] == "hello from stdin"
    await _assert_bridge(db_session, captured)


@pytest.mark.asyncio
async def test_run_api_error_emits_failed_terminal_and_exits_1(
    monkeypatch: pytest.MonkeyPatch,
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
    capsys: pytest.CaptureFixture[str],
) -> None:
    class _FakeReq:
        method = "POST"
        url = "https://x"

    seen: dict[str, Any] = {}

    async def raising(**kwargs: Any) -> TurnState:
        seen.update(kwargs)
        raise anthropic.APIConnectionError(request=cast(Any, _FakeReq()))

    monkeypatch.setattr(cmd_mod, "run_turn", raising)

    exit_code = await _run_conversation(rt=make_rt())
    assert exit_code == 1
    await _assert_bridge(db_session, seen)
    terminals = [
        json.loads(line)
        for line in capsys.readouterr().out.splitlines()
        if line.startswith("{") and '"terminal"' in line
    ]
    assert [t["status"] for t in terminals] == ["failed"]
    assert terminals[0]["error"]["kind"] == "upstream"


@pytest.mark.asyncio
async def test_run_conversation_past_deadline_exits_nonzero_with_a_ceiling_terminal_event(
    capsys: pytest.CaptureFixture[str],
    make_rt: RuntimeFactory,
    turn_ios: list[TurnIO],
) -> None:
    """Exercises the REAL driver (not a monkeypatched run_turn) so this test
    actually stands behind the claim that `daimon run` is ceiling-covered --
    a test built out of `_install_run_turn` would assert on a fake return
    value and pass identically even if the `deadline=` plumbing were deleted.
    """
    router = MARouter()
    idle_event = BetaManagedAgentsSessionStatusIdleEvent(
        id="evt_idle_1",
        type="session.status_idle",
        processed_at=datetime.now(UTC),
        stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
    )
    router.add(
        "GET",
        r"/v1/sessions/[^/]+/events/stream",
        lambda request, match: sse_response([idle_event.model_dump(mode="json")]),
    )
    router.add(
        "POST",
        r"/v1/sessions/[^/]+/events",
        lambda request, match: httpx.Response(200, json={"data": None}),
    )

    # The sleep is what makes the breach deterministic: `remaining_s` clamps
    # an already-past deadline to 0.001s, and an unslowed in-process fake
    # could finish inside that window (observed for headless_runner's own
    # assembly leg -- see 19-12-SUMMARY.md).
    async def _slow_stream(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/events/stream"):
            await asyncio.sleep(2.0)
        return router.dispatch(request)

    transport = httpx.MockTransport(_slow_stream)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    client = anthropic.AsyncAnthropic(api_key="test", http_client=http_client)

    exit_code = await _run_conversation(
        rt=make_rt(client),
        session_id="sess_ceiling",
        deadline=datetime.now(UTC) - timedelta(seconds=5),
    )

    assert exit_code == 1, "a ceiling breach must exit nonzero"
    assert_io_ran(turn_ios)

    # structlog's own log lines share stdout with the NDJSON protocol lines;
    # only lines that parse as JSON objects belong to the protocol.
    lines: list[dict[str, Any]] = []
    for raw_line in capsys.readouterr().out.splitlines():
        if not raw_line.strip():
            continue
        try:
            lines.append(json.loads(raw_line))
        except json.JSONDecodeError:
            continue
    failed_terminals = [
        line for line in lines if line.get("kind") == "terminal" and line.get("status") == "failed"
    ]
    assert len(failed_terminals) == 1, (
        "exactly one failed terminal NDJSON line must be emitted on a ceiling breach"
    )
    assert failed_terminals[0]["error"]["kind"] == "ceiling", (
        "the terminal failure's error kind must be 'ceiling'"
    )
    assert failed_terminals[0]["error"]["message"] == CEILING_MESSAGE, (
        "the terminal failure's error message must be the shared ceiling message"
    )
    assert not any(line.get("status") == "end_turn" for line in lines), (
        "a breach must never also emit a success terminal"
    )


@pytest.mark.asyncio
async def test_run_conversation_passes_the_tool_posture_to_the_driver(
    monkeypatch: pytest.MonkeyPatch,
    make_rt: RuntimeFactory,
    db_session: AsyncSession,
) -> None:
    """The observing wrapper must forward the tool-safety posture to the turn."""
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.approvals import unattended_decider
    from daimon.core.turn.posture import PolicyApproval

    captured: dict[str, Any] = {}
    _install_run_turn(monkeypatch, state=TurnState(), captured=captured)
    posture = PolicyApproval(decide=unattended_decider(ToolSafetyPolicy(enabled=True)))

    await _run_conversation(rt=make_rt(), tool_confirmation=posture)

    assert captured["tool_confirmation"] is posture
    await _assert_bridge(db_session, captured)
