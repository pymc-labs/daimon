"""View-shape tests for RoutinesPanelView (LayoutView): picker, buttons, gates."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest

# pyright: reportPrivateUsage=false
from daimon.adapters.discord.routines_panel.embeds import build_panel_container
from daimon.adapters.discord.routines_panel.panel import (
    RoutinesPanelView,
    _MoveButton,
    _PauseButton,
    _RoutinePicker,
    _ViewOutputButton,
)
from daimon.adapters.discord.routines_panel.state import (
    RoutineEntry,
    RoutinesPanelState,
)
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.routines import derive_glyph
from daimon.core.stores.domain import RoutineRow
from daimon.testing.builders import new_routine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession


def _make_row(**overrides: Any) -> RoutineRow:
    base: dict[str, Any] = {
        "id": uuid.uuid4(),
        "tenant_id": uuid.uuid4(),
        "created_by_user_id": None,
        "agent_id": "agent_a",
        "agent_name": "daimon",
        "cron_expr": "0 9 * * 1-5",
        "timezone": "UTC",
        "trigger_message": "summarize",
        "enabled": True,
        "next_fire_at": None,
        "last_fired_at": None,
        "last_error": None,
        "last_result_tail": None,
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    base.update(overrides)
    return RoutineRow.model_validate(base)


def _make_entry(*, sandbox_by: Any = None, **overrides: Any) -> RoutineEntry:
    row = _make_row(**overrides)
    glyph = derive_glyph(row)
    return RoutineEntry(
        routine=row,
        agent_name="agent",
        glyph=glyph,
        label=row.trigger_message[:60] or row.id.hex[:8],
        sandbox_by=sandbox_by,
    )


def _make_state(entries: list[RoutineEntry], *, over_cap: int = 0) -> RoutinesPanelState:
    return RoutinesPanelState.initial(rows=entries, over_cap_count=over_cap, agent_name_map={})


def _make_runtime() -> DiscordRuntime:
    runtime = MagicMock(spec=DiscordRuntime)
    runtime.turn_deps = SimpleNamespace(membership_resolver=None)
    return runtime


@pytest.fixture(autouse=True)
def _empty_policy_for_mock_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mock sessions get an empty access policy; a database session gets the real one."""
    from daimon.adapters.discord.routines_panel import panel as panel_mod

    real_policy = panel_mod.load_access_policy

    async def policy(session: Any, **kwargs: Any) -> Any:
        if isinstance(session, AsyncSession):
            return await real_policy(session, **kwargs)
        return TenantAccessPolicy()

    monkeypatch.setattr(panel_mod, "load_access_policy", policy)


@pytest.fixture(autouse=True)
def _no_moved_routines_for_mock_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mock session has no workflow moves; a database session gets the real lookup."""
    from daimon.core.posted_controls import routines as controls

    real = controls.migrated_workflows

    async def moved(session: Any, routine_ids: Any, **kw: Any) -> Any:
        return await real(session, routine_ids, **kw) if isinstance(session, AsyncSession) else {}

    monkeypatch.setattr(controls, "migrated_workflows", moved)


def _find_button(view: discord.ui.LayoutView, label: str) -> discord.ui.Button[Any]:
    """Walk all nested children of a LayoutView to find a button by label."""
    for child in view.walk_children():
        if isinstance(child, discord.ui.Button) and child.label == label:
            return child
    raise AssertionError(f"No button labeled {label!r}")


def _find_select(view: discord.ui.LayoutView) -> discord.ui.Select[Any]:
    """Walk all nested children to find the first Select component."""
    for child in view.walk_children():
        if isinstance(child, discord.ui.Select):
            return child
    raise AssertionError("No Select component found in view")


def test_picker_renders_one_option_per_entry() -> None:
    entries = [_make_entry(trigger_message=f"task-{i}") for i in range(3)]
    state = _make_state(entries)
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    assert len(picker.options) == 3, "picker must show one option per RoutineEntry"
    values = {opt.value for opt in picker.options}
    assert values == {str(e.routine.id) for e in entries}, (
        "option values must round-trip routine ids"
    )


def test_picker_description_format() -> None:
    """Picker option description must be '{glyph} {state} · {agent}' shape."""
    entry = _make_entry(trigger_message="x", cron_expr="0 9 * * 1-5")
    view = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    desc = picker.options[0].description
    assert desc is not None
    assert desc.startswith("Not run yet:"), "description must lead with the status words"
    # R3 spec: '{glyph} {state} · {agent}' — cron no longer in picker description
    assert "agent" in desc, "description must include the agent name"
    assert len(desc) <= 100, "description must respect the 100-char Discord ceiling"


def test_picker_description_does_not_contain_cron() -> None:
    """R3 change: cron demoted to panel subtext; picker description is '{glyph} {state} · {agent}'."""
    entry = _make_entry(trigger_message="x", cron_expr="0 9 * * 1-5")
    view = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    desc = picker.options[0].description or ""
    assert "0 9 * * 1-5" not in desc, (
        "cron expression must not appear in picker description (demoted to subtext in R3)"
    )


def test_picker_label_uses_trigger_message_truncated() -> None:
    entry = _make_entry(trigger_message="x" * 80)
    view = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    assert picker.options[0].label == entry.label, (
        "picker label must come from RoutineEntry.label (already truncated to 60)"
    )
    assert len(picker.options[0].label) <= 60


def test_picker_caps_at_25() -> None:
    entries = [_make_entry(trigger_message=f"t-{i:02d}") for i in range(30)]
    state = _make_state(entries)
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    assert len(picker.options) <= 25, "Discord StringSelect hard limit is 25 options"


def test_picker_disabled_when_empty_roster() -> None:
    state = _make_state([])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    assert picker.disabled is True, "empty roster must disable the picker"
    # Empty roster sentinel option
    assert picker.options[0].value == "__none__", "empty roster must use __none__ sentinel"


@pytest.mark.parametrize(
    ("entry", "label"),
    [
        (_make_entry(enabled=False), "Paused"),
        (_make_entry(enabled=True, last_fired_at=None), "Not run yet"),
        (
            _make_entry(
                enabled=True, last_fired_at=datetime(2026, 5, 1, tzinfo=UTC), last_error="boom"
            ),
            "Error recorded",
        ),
        (_make_entry(enabled=True, last_fired_at=datetime(2026, 5, 1, tzinfo=UTC)), "No errors"),
    ],
    ids=["paused", "never_run", "error", "success"],
)
def test_each_state_is_said_in_words_without_a_stripe(entry: RoutineEntry, label: str) -> None:
    """A Daimon card draws no stripe: the header's state label says what a colour did."""
    container = build_panel_container(
        _make_state([entry]), now=datetime(2026, 5, 14, 12, 0, tzinfo=UTC)
    )
    assert container.accent_colour is None
    assert label in _collect_text_display_content(container)[0]


def test_view_output_disabled_for_never_run() -> None:
    entry = _make_entry(last_fired_at=None)
    state = _make_state([entry])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    btn = next(b for b in view.walk_children() if isinstance(b, _ViewOutputButton))
    assert btn.disabled is True, "View-output must be disabled on a never-run routine"


def test_view_output_enabled_for_succeeded() -> None:
    entry = _make_entry(last_fired_at=datetime(2026, 5, 1, tzinfo=UTC), last_error=None)
    state = _make_state([entry])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    btn = next(b for b in view.walk_children() if isinstance(b, _ViewOutputButton))
    assert btn.disabled is False, "View-output must be enabled on a succeeded routine"


def test_pause_button_relabels_on_pause_state() -> None:
    running = _make_entry(enabled=True)
    state = _make_state([running])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    assert pause_btn.label == "⏸ Pause"
    assert pause_btn.style == discord.ButtonStyle.danger

    paused = _make_entry(enabled=False)
    state2 = _make_state([paused])
    view2 = RoutinesPanelView(state2, runtime=_make_runtime(), allowed_user_id=42)
    resume_btn = next(b for b in view2.walk_children() if isinstance(b, _PauseButton))
    assert resume_btn.label == "▶ Resume"
    assert resume_btn.style == discord.ButtonStyle.success


def test_move_button_is_offered_to_admins_only() -> None:
    """An admin may move a routine to a workflow; a member's panel has no such button."""
    entry = _make_entry(enabled=True)
    member = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    state = _make_state([entry])
    state.admin = True
    admin = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    assert not any(isinstance(b, _MoveButton) for b in member.walk_children())
    assert _find_button(admin, "Move to a workflow"), "an admin is offered the move"


def test_empty_roster_disables_all_but_done_and_refresh() -> None:
    state = _make_state([])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    picker = _find_select(view)
    assert picker.disabled is True
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    assert pause_btn.disabled is True
    view_output = next(b for b in view.walk_children() if isinstance(b, _ViewOutputButton))
    assert view_output.disabled is True
    done = _find_button(view, "Done")
    assert done.disabled is False, "Done must always be enabled"

    # Empty container shows the no-routines hint
    container = build_panel_container(state, now=datetime(2026, 5, 14, 12, 0, tzinfo=UTC))
    all_text = " ".join(
        child.content for child in container.children if isinstance(child, discord.ui.TextDisplay)
    )
    assert "No routines yet" in all_text or "No routines" in all_text, (
        "empty routines container must show the hint"
    )


@pytest.mark.parametrize(
    ("overrides", "line"),
    [
        ({}, "Sandbox tools: off"),
        ({"sandbox_by": "routine"}, "Sandbox tools: on (admin opt-in)"),
        (
            {"destination_kind": "dm", "destination_id": "u1", "created_by_user_id": "u1"},
            "Sandbox tools: off",
        ),
        ({"sandbox_by": "agent"}, "Sandbox tools: on for this agent (admin opt-in)"),
        (
            {
                "sandbox_by": "agent",
                "destination_kind": "dm",
                "destination_id": "u1",
                "created_by_user_id": "u1",
            },
            "Sandbox tools: on for this agent (admin opt-in)",
        ),
    ],
    ids=["default", "opted_in", "dm", "agent", "agent_dm"],
)
def test_panel_shows_the_routine_sandbox_opt_in(overrides: dict[str, Any], line: str) -> None:
    """The panel names the opt-in that decides: the routine's own or its agent's."""
    state = _make_state([_make_entry(**overrides)])
    container = build_panel_container(state, now=datetime(2026, 5, 14, 12, 0, tzinfo=UTC))
    text = " ".join(
        child.content for child in container.children if isinstance(child, discord.ui.TextDisplay)
    )
    assert line in text, text


@pytest.mark.asyncio
async def test_interaction_check_rejects_wrong_user() -> None:
    entry = _make_entry()
    view = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    interaction = MagicMock()
    interaction.user.id = 999
    interaction.response.send_message = AsyncMock()
    ok = await view.interaction_check(interaction)
    assert ok is False, "non-invoker must be rejected by the view's interaction_check"
    interaction.response.send_message.assert_called_once()


class _SessionCM:
    """Minimal async context manager that doubles as a transaction context."""

    def __init__(self, session: Any) -> None:
        self._session = session

    async def __aenter__(self) -> Any:
        return self._session

    async def __aexit__(self, *_: Any) -> None:
        return None


def _runtime_with_session(session: Any) -> MagicMock:
    runtime = _make_runtime()
    runtime.sessionmaker = MagicMock(return_value=_SessionCM(session))
    return runtime


class _TxCM:
    async def __aenter__(self) -> _TxCM:
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None


def _mock_session_with_row(row: RoutineRow | None) -> MagicMock:
    """Return a session-like MagicMock whose session.begin() yields a transaction CM."""
    session = MagicMock()
    session.begin = MagicMock(return_value=_TxCM())
    return session


@pytest.mark.asyncio
async def test_unauthorized_pause_click_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _make_row(
        created_by_user_id="999",
        enabled=True,
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )

    session = _mock_session_with_row(row)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # discord.py sets _view on attach; test re-binds

    pause_calls: list[Any] = []

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row

    async def _fake_pause(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        pause_calls.append((_s, _id))
        return row

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause,
    )

    interaction = MagicMock()
    interaction.user = MagicMock()
    interaction.user.id = 42  # not the creator (999)
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild_id = "G1"
    interaction.response.send_message = AsyncMock()
    interaction.response.is_done = MagicMock(return_value=True)
    interaction.edit_original_response = AsyncMock()

    await pause_btn.callback(interaction)

    interaction.response.send_message.assert_called_once()
    text = "\n".join(
        component_text(interaction.response.send_message.call_args.kwargs["view"].to_components())
    )
    assert "creator or a server admin" in text, (
        "non-creator non-admin must see the explicit gate message"
    )
    assert pause_calls == [], "no UPDATE must be issued on rejected click"


@pytest.mark.asyncio
async def test_creator_can_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _make_row(
        created_by_user_id="42",
        enabled=True,
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )
    session = _mock_session_with_row(row)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # test re-binding

    invoked: list[Any] = []

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row

    async def _fake_pause(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        invoked.append((_s, _id))
        return row

    async def _fake_rerender(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause,
    )
    monkeypatch.setattr("daimon.adapters.discord.routines_panel.panel._rerender", _fake_rerender)

    interaction = MagicMock()
    interaction.user = MagicMock()
    interaction.user.id = 42  # matches created_by_user_id="42"
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild_id = "G1"
    interaction.response.send_message = AsyncMock()

    await pause_btn.callback(interaction)
    assert len(invoked) == 1, "creator click must invoke pause_routine_via_panel"


@pytest.mark.asyncio
async def test_pause_callback_db_failure_sends_ephemeral_error_not_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A store failure inside the button callback must post an
    ephemeral error to the clicking user instead of raising out of the
    callback (T-95-07/T-95-08)."""
    row = _make_row(
        created_by_user_id="42",
        enabled=True,
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )
    session = _mock_session_with_row(row)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # test re-binding

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row

    async def _fake_pause_raises(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        raise SQLAlchemyError("db down")

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause_raises,
    )

    interaction = MagicMock()
    interaction.user = MagicMock()
    interaction.user.id = 42  # matches created_by_user_id="42"
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild_id = "G1"
    interaction.response.send_message = AsyncMock()
    interaction.response.is_done = MagicMock(return_value=False)

    await pause_btn.callback(interaction)  # must not raise

    interaction.response.send_message.assert_called_once()
    _args, kwargs = interaction.response.send_message.call_args
    assert kwargs.get("ephemeral") is True, "callback failure must post an ephemeral error"


@pytest.mark.asyncio
async def test_pause_callback_unexpected_error_sends_ephemeral_error_not_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The catch-all clause covers any exception, not just the typed tuple."""
    row = _make_row(
        created_by_user_id="42",
        enabled=True,
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )
    session = _mock_session_with_row(row)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # test re-binding

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row

    async def _fake_pause_raises(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        raise RuntimeError("boom")

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause_raises,
    )

    interaction = MagicMock()
    interaction.user = MagicMock()
    interaction.user.id = 42  # matches created_by_user_id="42"
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild_id = "G1"
    interaction.response.send_message = AsyncMock()
    interaction.response.is_done = MagicMock(return_value=False)

    await pause_btn.callback(interaction)  # must not raise

    interaction.response.send_message.assert_called_once()
    _args, kwargs = interaction.response.send_message.call_args
    assert kwargs.get("ephemeral") is True, "callback failure must post an ephemeral error"


@pytest.mark.asyncio
async def test_admin_can_pause_anyone(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _make_row(
        created_by_user_id="999",
        enabled=True,
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )
    session = _mock_session_with_row(row)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # test re-binding

    invoked: list[Any] = []

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row

    async def _fake_pause(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        invoked.append((_s, _id))
        return row

    async def _fake_rerender(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause,
    )
    monkeypatch.setattr("daimon.adapters.discord.routines_panel.panel._rerender", _fake_rerender)

    # Admin user is a real discord.Member-ish mock with manage_guild=True
    admin_member = MagicMock(spec=discord.Member)
    admin_member.id = 42
    admin_member.guild_permissions.manage_guild = True

    interaction = MagicMock()
    interaction.user = admin_member
    interaction.guild_id = "G1"
    interaction.response.send_message = AsyncMock()

    await pause_btn.callback(interaction)
    assert len(invoked) == 1, "admin click must invoke pause_routine_via_panel"


@pytest.mark.asyncio
async def test_picker_callback_value_outside_guild_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row_local = _make_row(
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="A"),
        enabled=True,
        created_by_user_id="42",
    )
    row_mismatched = _make_row(
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="B"),
        enabled=True,
        created_by_user_id="42",
    )
    entry = _make_entry()
    entry = RoutineEntry(
        routine=row_local,
        agent_name="a",
        glyph=entry.glyph,
        label="t",
    )
    session = _mock_session_with_row(row_mismatched)
    runtime = _runtime_with_session(session)
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    pause_btn = next(b for b in view.walk_children() if isinstance(b, _PauseButton))
    pause_btn._view = view  # type: ignore[attr-defined]  # test re-binding

    invoked: list[Any] = []

    async def _fake_get_routine(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        return row_mismatched

    async def _fake_pause(_s: Any, _id: Any, **_kw: Any) -> RoutineRow:
        invoked.append(_id)
        return row_mismatched

    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine", _fake_get_routine
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.pause_routine_via_panel",
        _fake_pause,
    )

    interaction = MagicMock()
    interaction.user = MagicMock()
    interaction.user.id = 42
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild_id = "A"  # local view's guild
    interaction.response.send_message = AsyncMock()

    await pause_btn.callback(interaction)
    interaction.response.send_message.assert_called_once()
    text = "\n".join(
        component_text(interaction.response.send_message.call_args.kwargs["view"].to_components())
    )
    assert "is from another server" in text, (
        "cross-guild routine ids must be rejected with an explicit message"
    )
    assert invoked == [], "no UPDATE must be issued for a cross-guild row"


def test_picker_is_attached_to_view() -> None:
    """Smoke: the _RoutinePicker class is actually the picker the view uses."""
    state = _make_state([_make_entry()])
    view = RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42)
    pickers = [c for c in view.walk_children() if isinstance(c, _RoutinePicker)]
    assert len(pickers) == 1, "view must attach exactly one _RoutinePicker instance"


# ---------------------------------------------------------------------------
# R3 V2 container builder tests (build_panel_container)
# ---------------------------------------------------------------------------


def _collect_text_display_content(container: discord.ui.Container[Any]) -> list[str]:
    """Walk container children and return .content for every TextDisplay."""
    result: list[str] = []
    for child in container.children:
        if isinstance(child, discord.ui.TextDisplay):
            result.append(child.content)
    return result


_NOW = datetime(2026, 5, 14, 12, 0, tzinfo=UTC)


def test_panel_container_header_contains_trigger_message() -> None:
    entry = _make_entry(trigger_message="daily standup")
    state = _make_state([entry])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    assert any("daily standup" in t for t in texts), (
        "header TextDisplay must contain the trigger message"
    )


def test_panel_container_subtext_contains_cron_and_agent() -> None:
    entry = _make_entry(trigger_message="standup", cron_expr="0 9 * * 1-5")
    entry_with_agent = RoutineEntry(
        routine=entry.routine,
        agent_name="my-agent",
        glyph=entry.glyph,
        label=entry.label,
    )
    state = _make_state([entry_with_agent])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    header_text = texts[0]
    assert "weekdays at 09:00 UTC" in header_text, "subtext line must contain the cron expression"
    assert "my-agent" in header_text, "subtext line must contain the agent name"
    # Cron/agent must NOT appear as separate body groups
    body_texts = texts[1:]
    for body in body_texts:
        assert "**Agent**" not in body, "agent must be demoted to subtext, not a body group"
        assert "**Schedule**" not in body, "schedule must be demoted to subtext, not a body group"


def test_panel_container_body_contains_next_run_line() -> None:
    next_fire = datetime(2026, 5, 14, 13, 0, tzinfo=UTC)  # 1h from _NOW
    entry = _make_entry(next_fire_at=next_fire)
    state = _make_state([entry])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    body_texts = texts[1:]
    assert any("Next run: May 14 at 13:00 UTC" in t for t in body_texts), (
        "body must contain '⏱ **Next run in …' timeline line"
    )


def test_panel_container_body_contains_last_run_dim_line_for_prior_run() -> None:
    next_fire = datetime(2026, 5, 14, 13, 0, tzinfo=UTC)
    last_fire = datetime(2026, 5, 14, 11, 0, tzinfo=UTC)  # 1h before _NOW
    entry = _make_entry(next_fire_at=next_fire, last_fired_at=last_fire, last_error=None)
    state = _make_state([entry])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    body_texts = texts[1:]
    assert any("-# Last started 1 hour ago" in t for t in body_texts), (
        "body must contain '-# last run …' dim line for a routine with a prior run"
    )


def test_panel_container_no_last_run_dim_line_for_never_run() -> None:
    entry = _make_entry(last_fired_at=None)
    state = _make_state([entry])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    body_texts = texts[1:]
    assert not any("-# last run" in t for t in body_texts), (
        "never-run routine must not render a '-# last run' dim line"
    )


def test_panel_container_empty_roster_returns_container_with_hint() -> None:
    state = _make_state([])
    container = build_panel_container(state, now=_NOW)
    texts = _collect_text_display_content(container)
    assert any("No routines yet" in t for t in texts), (
        "empty-roster container must show the no-routines hint"
    )
    assert container.accent_colour is None, "empty-roster container must have no accent"


@pytest.mark.parametrize("clicker", [123, 999])
async def test_private_delivery_choice_belongs_to_owner_only(
    db_session_factory, monkeypatch, clicker
):
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.stores.routines import get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        row = await new_routine(
            session,
            tenant,
            created_by_user_id="123",
            agent_id="ag",
            cron_expr="0 9 * * *",
            trigger_message="summary",
        )
    glyph = derive_glyph(row)
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=glyph, label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=clicker)
    picker = next(
        child for child in view.walk_children() if isinstance(child, panel_mod._DestinationPicker)
    )
    picker._values = ["dm"]
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = clicker
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    monkeypatch.setattr(panel_mod, "_rerender", AsyncMock())
    await picker.callback(interaction)
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.destination_kind == ("dm" if clicker == 123 else None)
    if clicker == 123:
        assert after.destination_id == "123"
    else:
        assert "Only the routine owner" in interaction.followup.send.await_args.args[0]


async def test_panel_cannot_clear_a_private_jobs_delivery(db_session_factory, monkeypatch):
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.stores.routines import get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        row = await new_routine(
            session, tenant, created_by_user_id="123", destination_kind="dm", private=True
        )
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=derive_glyph(row), label="job")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    picker = next(
        child for child in view.walk_children() if isinstance(child, panel_mod._DestinationPicker)
    )
    picker._values = ["none"]
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = 123
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    monkeypatch.setattr(panel_mod, "_rerender", AsyncMock())
    await picker.callback(interaction)
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
    assert saved is not None and (saved.private, saved.destination_kind, saved.destination_id) == (
        True,
        "dm",
        "123",
    )
    sent = interaction.followup.send.await_args.kwargs["view"]
    assert "A private job reports to your private chat" in "\n".join(
        component_text(sent.to_components())
    )


@pytest.mark.parametrize("held", [True, False])
async def test_private_delivery_for_a_role_gated_agent_needs_the_owners_live_roles(
    db_session_factory, monkeypatch, held
):
    """Choosing DM delivery reads the owner's roles live; clearing it reads nothing."""
    from daimon.adapters.discord.routines_panel import forms as forms_mod
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.authz import Subject
    from daimon.core.routine_service import ROLES_REQUIRED_REFUSAL
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.routines import create_routine, get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        row = await create_routine(
            session,
            tenant_id=tenant.id,
            created_by_user_id="123",
            agent_id="ag",
            agent_name="daimon",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="summary",
        )
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("7",))}),
        )
    deferred: list[bool] = []
    subject = Subject(
        platform_user_id="123",
        role_ids=("7",) if held else (),
        verified_membership=True,
        membership_fresh=True,
    )

    async def resolve(*_args, **_kwargs):
        # Roles come from Discord: only after the interaction is answered.
        deferred.append(interaction.response.defer.await_count >= 1)
        return subject

    live = AsyncMock(side_effect=resolve)
    monkeypatch.setattr(forms_mod, "resolve_subject", live)
    monkeypatch.setattr(
        panel_mod,
        "find_agent_by_daimon_tag",
        AsyncMock(return_value=SimpleNamespace(id="ag", name="daimon", metadata={})),
    )
    monkeypatch.setattr(panel_mod, "_rerender", AsyncMock())
    glyph = derive_glyph(row)
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=glyph, label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    runtime.anthropic = MagicMock()
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    picker = next(
        child for child in view.walk_children() if isinstance(child, panel_mod._DestinationPicker)
    )
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = 123
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    picker._values = ["none"]
    await picker.callback(interaction)
    live.assert_not_awaited()
    picker._values = ["dm"]
    await picker.callback(interaction)
    assert live.await_args.kwargs["require_fresh"] is True, "roles must be read live"
    assert deferred == [True], "the interaction is answered before roles are read"
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.destination_kind == ("dm" if held else None), "only a role holder picks DM"
    if not held:
        interaction.followup.send.assert_awaited_once_with(ROLES_REQUIRED_REFUSAL, ephemeral=True)


@pytest.mark.parametrize(
    ("enabled", "held", "reads_roles", "changed"),
    [(False, True, True, True), (False, False, True, False), (True, False, False, True)],
    ids=["resume_with_role", "resume_without_role", "pause_never_checked"],
)
async def test_creator_resume_checks_live_roles_after_answering_but_pause_does_not(
    db_session_factory, monkeypatch, enabled, held, reads_roles, changed
):
    """Resume reads the creator's roles live, after the defer; Pause never does."""
    from daimon.adapters.discord.routines_panel import forms as forms_mod
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.access_policy import AgentRule
    from daimon.core.authz import Subject
    from daimon.core.routine_service import ROLES_REQUIRED_REFUSAL
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.routines import create_routine, get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="G1")
        row = await create_routine(
            session,
            tenant_id=tenant.id,
            created_by_user_id="123",
            agent_id="ag",
            agent_name="daimon",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="summary",
            enabled=enabled,
        )
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("7",))}),
        )
    reads: list[bool] = []
    subject = Subject(
        platform_user_id="123",
        role_ids=("7",) if held else (),
        verified_membership=True,
        membership_fresh=True,
    )

    async def resolve(*_args, **_kwargs):
        reads.append(interaction.response.defer.await_count >= 1)
        return subject

    monkeypatch.setattr(forms_mod, "resolve_subject", AsyncMock(side_effect=resolve))
    monkeypatch.setattr(
        panel_mod,
        "find_agent_by_daimon_tag",
        AsyncMock(return_value=SimpleNamespace(id="ag", name="daimon", metadata={})),
    )
    monkeypatch.setattr(panel_mod.checks, "is_guild_admin", AsyncMock(return_value=False))
    monkeypatch.setattr(panel_mod, "_rerender", AsyncMock())
    glyph = derive_glyph(row)
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=glyph, label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    runtime.anthropic = MagicMock()
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    button = next(child for child in view.walk_children() if isinstance(child, _PauseButton))
    button._view = view
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = 123
    interaction.guild_id = "G1"
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.followup.send = AsyncMock()
    await button.callback(interaction)
    assert bool(reads) is reads_roles, "only Resume reads the creator's roles"
    assert all(reads), "the interaction is answered before roles are read"
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None
    assert after.enabled is (not enabled if changed else enabled), "only a role holder resumes"
    if not changed:
        interaction.followup.send.assert_awaited_once_with(ROLES_REQUIRED_REFUSAL, ephemeral=True)


@pytest.mark.parametrize("private", [False, True], ids=["shared", "private"])
async def test_panel_resume_refuses_a_later_restricted_dm_source(
    db_session_factory, private: bool
) -> None:
    from daimon.core.access_policy import ChannelRule
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.routines import get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="G1")
        row = await new_routine(
            session, tenant, created_by_user_id="123", agent_id="ag", agent_name="daimon",
            destination_kind="dm", destination_id="123", source_channel_id="456",
            enabled=False, private=private,
        )  # fmt: skip
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(channel_rules={"456": ChannelRule(readers="inside")}),
        )

    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=derive_glyph(row), label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    runtime.anthropic = MagicMock()
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    button = next(child for child in view.walk_children() if isinstance(child, _PauseButton))
    button._view = view
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = 123
    interaction.guild_id = "G1"
    interaction.guild.owner_id = 123
    interaction.user.guild_permissions.administrator = True
    interaction.user.guild_permissions.manage_guild = True
    interaction.response.defer = AsyncMock()
    interaction.response.is_done.return_value = True
    interaction.followup.send = AsyncMock()
    await button.callback(interaction)
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
    assert after is not None and after.enabled is False
    notice = interaction.followup.send.await_args.kwargs["view"]
    assert "a routine from a restricted source cannot deliver by DM" in "\n".join(
        component_text(notice.to_components())
    )


async def test_panel_can_clear_dm_after_source_is_restricted(db_session_factory) -> None:
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.access_policy import ChannelRule
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.routines import get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="G1")
        row = await new_routine(
            session, tenant, created_by_user_id="123", agent_id="ag", agent_name="daimon",
            destination_kind="dm", destination_id="123", source_channel_id="456",
        )  # fmt: skip
        await set_access_policy(
            session, tenant_id=tenant.id,
            policy=TenantAccessPolicy(channel_rules={"456": ChannelRule(readers="inside")}),
        )  # fmt: skip

    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=derive_glyph(row), label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    runtime.anthropic = MagicMock()
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    picker = next(
        child for child in view.walk_children() if isinstance(child, panel_mod._DestinationPicker)
    )
    picker._values = ["none"]
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = 123
    interaction.guild_id = "G1"
    interaction.response.defer = AsyncMock()
    interaction.response.is_done.return_value = True
    interaction.followup.send = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    await picker.callback(interaction)
    async with db_session_factory() as session:
        changed = await get_routine(session, row.id, tenant_id=tenant.id)
    assert changed is not None and changed.destination_kind is None


@pytest.mark.parametrize("clear_first", [False, True])
@pytest.mark.parametrize("restricted", [False, True])
async def test_panel_thread_dm_conversion_retains_and_checks_thread(
    db_session_factory, monkeypatch, restricted, clear_first
):
    from daimon.adapters.discord.routines_panel import panel as panel_mod
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.routines import get_routine
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="424242")
        row = await new_routine(
            session,
            tenant,
            created_by_user_id="123",
            agent_id="ag",
            cron_expr="0 9 * * *",
            trigger_message="summary",
            destination_kind="thread",
            destination_id="789",
            channel_id="456",
        )
        if restricted:
            await set_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(channel_rules={"789": ChannelRule(readers="inside")}),
            )

    glyph = derive_glyph(row)
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph=glyph, label="summary")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    runtime.settings = MagicMock()
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=123)
    picker = next(
        child for child in view.walk_children() if isinstance(child, panel_mod._DestinationPicker)
    )
    picker._values = ["dm"]
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = 123
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    monkeypatch.setattr(panel_mod, "_rerender", AsyncMock())
    if clear_first:
        picker._values = ["none"]
        await picker.callback(interaction)
        async with db_session_factory.begin() as session:
            cleared = await get_routine(session, row.id, tenant_id=tenant.id)
            assert cleared is not None and cleared.destination_kind is None
            assert (cleared.source_channel_id, cleared.source_thread_id) == ("456", "789")
            await set_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(channel_rules={"789": ChannelRule(readers="inside")}),
            )
        picker._values = ["dm"]
    await picker.callback(interaction)
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
    assert saved is not None
    assert saved.destination_kind == (None if clear_first else "thread" if restricted else "dm")
    assert saved.delivery_payload is None
    if restricted or clear_first:
        sent = interaction.followup.send.await_args.kwargs["view"]
        assert "restricted source" in "\n".join(component_text(sent.to_components()))
    else:
        assert (saved.channel_id, saved.source_thread_id) == ("456", "789")
        async with db_session_factory.begin() as session:
            await set_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(channel_rules={"789": ChannelRule(readers="inside")}),
            )
        await picker.callback(interaction)
        sent = interaction.followup.send.await_args.kwargs["view"]
        assert "restricted source" in "\n".join(component_text(sent.to_components()))

    from daimon.core.routine_delivery import poll_deliveries_once

    async def unexpected_dm_post(row):
        raise AssertionError("clearing/converting delivery must not perform DM I/O")

    assert (
        await poll_deliveries_once(
            db_session_factory, platform="discord", post=unexpected_dm_post, now=_NOW
        )
        == 0
    )


@pytest.mark.parametrize("clicker", [123, 999])
@pytest.mark.parametrize("failed", [False, True])
async def test_legacy_private_output_button_checks_owner(
    db_session_factory, monkeypatch, clicker, failed
):
    from daimon.core.stores.routines import get_routine, record_result
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        row = await new_routine(
            session,
            tenant,
            created_by_user_id="123",
            agent_id="ag",
            cron_expr="0 9 * * *",
            trigger_message="legacy",
            enabled=False,
        )
        await record_result(
            session,
            row.id,
            tail="personal-memory-sentinel",
            error="private-error" if failed else None,
        )
        row = await get_routine(session, row.id, tenant_id=tenant.id)
    assert row is not None
    entry = RoutineEntry(routine=row, agent_name="daimon", glyph="⏸", label="legacy")
    runtime = _make_runtime()
    runtime.sessionmaker = db_session_factory
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=clicker)
    button = next(child for child in view.walk_children() if isinstance(child, _ViewOutputButton))
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user.id = clicker
    interaction.user.guild_permissions.manage_guild = True
    interaction.response.send_message = AsyncMock()
    await button.callback(interaction)
    call = interaction.response.send_message.await_args
    if clicker == 123:
        texts = [
            child.content
            for child in call.kwargs["view"].walk_children()
            if isinstance(child, discord.ui.TextDisplay)
        ]
        assert any(("private-error" if failed else "personal-memory-sentinel") in t for t in texts)
    else:
        assert "Only the owner" in call.args[0]
        assert "view" not in call.kwargs


async def test_resume_race_replies_already_running_without_callback_error(monkeypatch):
    from daimon.core.errors import RoutineAlreadyRunning

    entry = _make_entry(
        enabled=False,
        created_by_user_id="42",
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id="G1"),
    )
    runtime = _runtime_with_session(_mock_session_with_row(entry.routine))
    view = RoutinesPanelView(_make_state([entry]), runtime=runtime, allowed_user_id=42)
    button = next(child for child in view.walk_children() if isinstance(child, _PauseButton))
    button._view = view
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.get_routine",
        AsyncMock(return_value=entry.routine),
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.checks.is_guild_admin",
        AsyncMock(return_value=False),
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.routines_panel.panel.resume_routine_via_panel",
        AsyncMock(side_effect=RoutineAlreadyRunning("already running")),
    )
    error = AsyncMock()
    monkeypatch.setattr("daimon.adapters.discord.routines_panel.panel._send_callback_error", error)
    interaction = MagicMock()
    interaction.user.id = 42
    interaction.guild_id = "G1"
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    await button.callback(interaction)
    interaction.followup.send.assert_awaited_once()
    sent = interaction.followup.send.await_args.kwargs
    assert "\n".join(component_text(sent["view"].to_components())) == "This routine is already on."
    assert sent["ephemeral"] is True
    error.assert_not_awaited()


def test_open_in_web_link_button_opens_the_selected_routine() -> None:
    """With links the panel offers one link button to the selected routine; without, none."""
    from daimon.core.web_links import WebLinks

    entry = _make_entry()
    links = WebLinks("https://app.example.com", frozenset({"routines"})).for_tenant(
        entry.routine.tenant_id, admin=True
    )
    state = RoutinesPanelState.initial(
        rows=[entry], over_cap_count=0, agent_name_map={}, links=links
    )
    button = _find_button(
        RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42), "Open in web"
    )
    assert button.url == links.routine(entry.routine.id), "it opens the selected routine"
    assert button.style == discord.ButtonStyle.link, "it is a link button"
    plain = RoutinesPanelView(_make_state([entry]), runtime=_make_runtime(), allowed_user_id=42)
    labels = [c.label for c in plain.walk_children() if isinstance(c, discord.ui.Button)]
    assert "Open in web" not in labels, "no web app, no button"


def test_open_in_web_link_button_on_an_empty_panel_opens_the_routines_list() -> None:
    """With no routines the panel still links to the web app's routines page."""
    from daimon.core.web_links import WebLinks

    tenant = uuid.uuid4()
    links = WebLinks("https://app.example.com", frozenset({"routines"})).for_tenant(
        tenant, admin=True
    )
    state = RoutinesPanelState.initial(rows=[], over_cap_count=0, agent_name_map={}, links=links)
    button = _find_button(
        RoutinesPanelView(state, runtime=_make_runtime(), allowed_user_id=42), "Open in web"
    )
    assert button.url == links.routine(), "it opens the list"
