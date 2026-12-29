"""The platform-neutral confirmation card and the in-process click rendezvous."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from daimon.core.confirmation import (
    CONFIRMATION_TIMEOUT,
    ConfirmationPrompt,
    PendingConfirmations,
    no_confirmation_surface,
    prompt_for_tool_call,
)
from daimon.core.posted_controls.confirmation import (
    build_confirmation_blocks,
    build_confirmation_card,
    confirmation_card_text,
    confirmation_custom_id,
    parse_confirmation_custom_id,
)
from daimon.core.tool_safety import ToolCall
from daimon.testing.stopped_clock import stopped_clock

_NOW = datetime(2026, 9, 28, 12, 0, tzinfo=UTC)


def _prompt() -> ConfirmationPrompt:
    call = ToolCall(
        tool_use_id="tu_1",
        server_name="linear",
        tool_name="create_issue",
        input={"title": "Bug", "team": "ENG"},
    )
    return prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)


def test_the_prompt_uses_plain_labels_without_tool_names() -> None:
    prompt = _prompt()
    assert prompt.title == 'Create issue "Bug" on linear?'
    assert prompt.action == 'Create issue "Bug" on linear'
    assert prompt.denied_action == "Create issue on linear not completed"
    assert prompt.consequence is None
    assert prompt.detail_lines == ("Title: Bug", "Team: ENG")
    assert prompt.expires_at == _NOW + CONFIRMATION_TIMEOUT


def test_a_generic_card_without_title_or_name_shows_server_and_first_detail() -> None:
    call = ToolCall(
        tool_use_id="tu_file",
        server_name="docs",
        tool_name="file",
        input={"ref": "i:1a2b3c4d", "n": 0},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert prompt.title == "File on docs?"
    assert prompt.consequence == "Ref: i:1a2b3c4d"
    assert prompt.action == "File on docs"
    assert prompt.denied_action == "File on docs not completed"
    assert prompt.detail_lines == ("Ref: i:1a2b3c4d", "N: 0")


def test_a_generic_own_server_card_does_not_name_internal_server() -> None:
    call = ToolCall(
        tool_use_id="tu_own",
        server_name="daimon-mcp",
        tool_name="custom_action",
        input={"target": "alpha"},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert prompt.title == "Custom action?"
    assert prompt.consequence == "Target: alpha"
    assert "daimon-mcp" not in prompt.title
    assert "daimon-mcp" not in (prompt.consequence or "")


def test_a_long_generic_input_is_cut_to_a_short_line() -> None:
    call = ToolCall(
        tool_use_id="tu_1", server_name="s", tool_name="write_doc", input={"body": "x" * 5000}
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert prompt.title == "Write doc on s?"
    assert prompt.consequence is None
    assert prompt.detail_lines[0].startswith("Body: ")
    assert prompt.detail_lines[0].endswith("…")
    assert len(prompt.detail_lines[0]) < 90


@pytest.mark.parametrize(
    "tool_input",
    [
        {"api_key": "sk-live-12345"},
        {"authorization": "Bearer xyz"},
        {"body": "private draft text"},
        {"sql": "select * from payroll"},
        {"target": "https://example.com/?token=private"},
    ],
)
def test_generic_card_face_hides_non_locator_and_sensitive_inputs(
    tool_input: dict[str, object],
) -> None:
    call = ToolCall(
        tool_use_id="tu_sensitive",
        server_name="crm",
        tool_name="run_action",
        input=tool_input,
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert prompt.title == "Run action on crm?"
    assert prompt.consequence is None
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    fallback = confirmation_card_text(card)
    for value in tool_input.values():
        assert str(value) not in prompt.title
        assert str(value) not in fallback


def test_a_naive_expiry_is_refused() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        ConfirmationPrompt(
            title="t", requester_platform_user_id="U1", expires_at=datetime(2026, 1, 1)
        )


@pytest.mark.parametrize(
    ("state", "mark"),
    [
        ("pending", "Create issue"),
        ("approved", "Approved"),
        ("denied", "Denied"),
        ("expired", "Expired"),
        ("stopped", "Stopped"),
    ],
)
def test_every_state_leads_with_its_mark(state: str, mark: str) -> None:
    token = "tok_abcdefgh" if state == "pending" else None
    card = build_confirmation_card(_prompt(), state=state, token=token)  # type: ignore[arg-type]
    assert card.headline.startswith(mark)
    assert card.detail_lines == (_prompt().detail_lines if state == "pending" else ())


def test_a_direct_message_card_names_nobody_where_one_person_is_there() -> None:
    prompt = _prompt()
    pending = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", direct=True)
    assert pending.footer == "Expires {expires}", "no 'Only U1 can approve or deny'"
    said = {
        (state, how): build_confirmation_card(
            prompt, state=state, how=how, answered_by_platform_user_id="U1", direct=True
        )
        for state, how in [
            ("approved", "once"),
            ("approved", "always"),
            ("approved", "channel"),
            ("denied", "once"),
        ]
    }
    assert [card.footer for card in said.values()] == [
        "Approved once.",
        "Always allowed.",
        "Always allowed.",
        "Denied.",
    ], "no 'by U1' and no 'Approved once by U1'"
    shared = build_confirmation_card(
        prompt, state="approved", how="once", answered_by_platform_user_id="U1"
    )
    assert shared.footer == "Approved once by {actor}", "a shared room still names who answered"
    assert build_confirmation_card(prompt, state="pending", token="tok_abcdefgh").footer == (
        "Only {requester} can approve or deny\nExpires {expires}"
    )


def test_an_unanswered_direct_message_card_says_what_to_do() -> None:
    card = build_confirmation_card(_prompt(), state="expired", direct=True)
    assert (card.headline, card.footer) == (
        "Not answered in time.",
        "Ask again if it still matters.",
    )


def test_only_a_pending_card_carries_a_token() -> None:
    with pytest.raises(ValueError):
        build_confirmation_card(_prompt(), state="pending")
    with pytest.raises(ValueError):
        build_confirmation_card(_prompt(), state="approved", token="tok_abcdefgh")


def test_slack_blocks_carry_buttons_only_while_pending() -> None:
    prompt = _prompt()
    pending = build_confirmation_blocks(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh"), prompt=prompt
    )
    actions = [b for b in pending if b["type"] == "actions"]
    assert [e["action_id"] for e in actions[0]["elements"]] == [
        "dcf:tok_abcdefgh:approve",
        "dcf:tok_abcdefgh:deny",
        "dcf:tok_abcdefgh:details",
    ]
    assert "<@U1>" in pending[-1]["elements"][0]["text"]
    assert pending[-1]["elements"][0]["text"].startswith("Only <@U1> can approve or deny\nExpires ")
    assert "Expires at <!date^" in pending[-1]["elements"][0]["text"]
    assert "^{time}|" in pending[-1]["elements"][0]["text"]
    assert "|12:10 UTC>" in pending[-1]["elements"][0]["text"]
    assert " · " not in str(pending)
    assert "on linear?" in str(pending)
    assert "create_issue" not in str(pending)
    fallback = confirmation_card_text(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    )
    assert "on linear?" in fallback and "create_issue" not in fallback
    assert " · " not in fallback
    approved = build_confirmation_blocks(
        build_confirmation_card(prompt, state="approved", answered_by_platform_user_id="U1"),
        prompt=prompt,
    )
    assert not [b for b in approved if b["type"] == "actions"]


def test_slack_tool_words_use_plain_text_blocks() -> None:
    value = "*x* `x` @everyone <@123456789012345678>"
    prompt = ConfirmationPrompt(
        title=f'Publish "{value}"?',
        consequence=f"Anyone with the link can open {value}.",
        detail_lines=(f"File: {value}",),
        requester_platform_user_id="U1",
        expires_at=_NOW,
    )
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    blocks = build_confirmation_blocks(card, prompt=prompt)
    assert blocks[0]["text"] == {"type": "plain_text", "text": prompt.title}
    assert blocks[1]["text"] == {"type": "plain_text", "text": prompt.consequence}
    assert all(line not in str(blocks) for line in prompt.detail_lines)
    assert confirmation_card_text(card) == f"{prompt.title}\n{prompt.consequence}"


def test_button_ids_round_trip() -> None:
    assert parse_confirmation_custom_id(confirmation_custom_id("tok_abcdefgh", "approve")) == (
        "tok_abcdefgh",
        "approved",
    )
    assert parse_confirmation_custom_id(confirmation_custom_id("tok_abcdefgh", "deny")) == (
        "tok_abcdefgh",
        "denied",
    )
    assert parse_confirmation_custom_id("ztc:abc") is None


async def test_the_default_hook_refuses() -> None:
    assert await no_confirmation_surface(_prompt()) == "denied"


async def test_pending_confirmations_resolve_once() -> None:
    pending = PendingConfirmations()
    token, future = pending.open()
    waiter = asyncio.create_task(pending.wait(token, future, timeout_s=5))
    assert pending.resolve(token, "approved") is True
    assert pending.resolve(token, "denied") is False
    assert await waiter == "approved"


async def test_pending_confirmations_expire() -> None:
    pending = PendingConfirmations()
    token, future = pending.open()
    assert await pending.wait(token, future, timeout_s=0.01) == "expired"
    assert pending.resolve(token, "approved") is False


@pytest.mark.parametrize(
    ("tool", "input", "title", "consequence", "denied"),
    [
        (
            "create_notebook_upload_url",
            {"slug": "memecoin-scan"},
            'Publish notebook "memecoin-scan"?',
            "Anyone with the link can open it.",
            'Notebook "memecoin-scan" not published',
        ),
        (
            "create_notebook_upload_url",
            {"slug": "memecoin-scan", "editable": True},
            'Publish notebook "memecoin-scan"?',
            "Anyone with the link can open and edit it.",
            'Notebook "memecoin-scan" not published',
        ),
        (
            "create_notebook_upload_url",
            {},
            "Publish notebook?",
            "Anyone with the link can open it.",
            "Notebook not published",
        ),
        (
            "create_attachment_upload_url",
            {"name": "cg_meme.csv", "slug": "memecoin-scan"},
            'Upload "cg_meme.csv" to notebook "memecoin-scan"?',
            "Anyone with the notebook's link can open this file.",
            '"cg_meme.csv" not uploaded',
        ),
        (
            "publish_report",
            {"title": "Trends", "recipients": "team"},
            'Publish report "Trends"?',
            "Shared with team. Anyone with the link can open it.",
            'Report "Trends" not published',
        ),
        (
            "add_skill",
            {"name": "Research", "agent": "Daimon"},
            'Add skill "Research" to Daimon?',
            "This changes Daimon for everyone who uses it.",
            'Skill "Research" not added',
        ),
        (
            "sync_skills",
            {"url": "https://github.com/o/r", "agent_name": "Daimon", "preview": "Adds: a."},
            "Import skills from GitHub?",
            "These skills become text Daimon follows.",
            "Skills not imported",
        ),
        (
            "sync_skills",
            {"url": "https://github.com/o/r", "preview": "Adds: a."},
            "Import skills from GitHub?",
            "These skills join the shared skill library.",
            "Skills not imported",
        ),
        (
            "resync_agent_skills",
            {"agent_id": "ag", "preview": "x"},
            "Refresh an agent's skills from GitHub?",
            "The agent's skills are replaced by what its repos hold now.",
            "Skills not refreshed",
        ),
        (
            "save_library_skill_files",
            {"skill_id": "sk", "preview": "x"},
            "Save a change to a shared skill?",
            "Every agent that has this skill follows the new text.",
            "Skill not changed",
        ),
        (
            "save_agent_skill_files",
            {"agent_id": "ag", "preview": "x"},
            "Save a change to an agent's skill?",
            "The agent follows the new text from its next reply.",
            "Skill not changed",
        ),
    ],
)
def test_approved_words_for_each_call_kind(
    tool: str, input: dict[str, object], title: str, consequence: str, denied: str
) -> None:
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    call = ToolCall(tool_use_id="tu", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=input)
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    if "skill" in tool and tool != "add_skill":  # a plan's card leads with the plan itself
        assert (prompt.consequence or "").endswith(consequence)
        consequence = prompt.consequence or ""
    assert (prompt.title, prompt.consequence, prompt.denied_action) == (title, consequence, denied)
    assert "origin_context_id" not in "\n".join(prompt.detail_lines)


def test_details_hide_plumbing_but_keep_scope() -> None:
    call = ToolCall(
        tool_use_id="tu",
        server_name="daimon-mcp",
        tool_name="create_attachment_upload_url",
        input={"name": "cg_meme.csv", "slug": "memecoin-scan", "origin_context_id": "secret"},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert prompt.detail_lines == ("File: cg_meme.csv", "Notebook: memecoin-scan")


def test_details_use_plain_labels_for_publish_report_and_skill() -> None:
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    report = prompt_for_tool_call(
        ToolCall(
            tool_use_id="tu",
            server_name=DAIMON_SERVER_NAME,
            tool_name="publish_report",
            input={
                "title": "Q3 summary",
                "recipients": [{"name": "Alice", "label": "alice@x.com"}],
                "cap_usd": 5,
            },
        ),
        requester_platform_user_id="U1",
        now=_NOW,
    )
    assert report.detail_lines == (
        "Report: Q3 summary",
        "Shared with: alice@x.com",
        "Spending cap: $5",
    )
    skill = prompt_for_tool_call(
        ToolCall(
            tool_use_id="tu",
            server_name=DAIMON_SERVER_NAME,
            tool_name="add_skill",
            input={
                "agent_name": "Daimon",
                "path": "skills/notes",
                "repo_url": "https://example.com/repo",
            },
        ),
        requester_platform_user_id="U1",
        now=_NOW,
    )
    assert skill.detail_lines == ("Skill: notes", "Agent: Daimon", "Source: GitHub repo")


def test_generic_details_skip_plumbing_ids_nested_inputs_and_long_urls() -> None:
    prompt = prompt_for_tool_call(
        ToolCall(
            tool_use_id="tu-secret",
            server_name="linear",
            tool_name="create_issue",
            input={
                "title": "Bug",
                "team_id": "T123",
                "origin_context_id": "secret",
                "url": "https://example.com/" + "x" * 70,
                "metadata": {"private": "value"},
                "priority": 2,
                "note": "x" * 100,
            },
        ),
        requester_platform_user_id="U1",
        now=_NOW,
    )
    assert prompt.title == 'Create issue "Bug" on linear?'
    assert prompt.detail_lines == ("Title: Bug", "Priority: 2", "Note: " + "x" * 79 + "…")
    shown = "\n".join((prompt.title, *prompt.detail_lines))
    assert "tu-secret" not in shown and "secret" not in shown
    assert "{" not in shown and "https://" not in shown


async def test_a_slow_card_edit_returns_within_budget_and_still_lands() -> None:
    """Staging, 2026-10-09: two of six expiry edits timed out at 2s and were
    cancelled, so those cards kept live buttons. The turn must not wait past
    the budget, but the edit must still finish."""
    import asyncio

    from daimon.core.posted_controls.lifecycle import edit_card_within, pending_card_edits

    release = asyncio.Event()
    landed: list[str] = []

    async def slow_edit() -> None:
        await release.wait()
        landed.append("expired")

    with stopped_clock() as clock:
        waiting = asyncio.create_task(
            edit_card_within(
                slow_edit(),
                card_key="card-1",
                budget_s=0.05,
                failure_errors=(ValueError,),
                failed_event="test.edit_failed",
            )
        )
        await clock.advance(0.051)
        assert waiting.done(), "the turn waits no longer than the budget"
    assert landed == [] and pending_card_edits() == 1
    release.set()
    for _ in range(20):
        if landed:
            break
        await asyncio.sleep(0)
    assert landed == ["expired"], "the edit finishes in the background"
    await asyncio.sleep(0)  # the done-callback runs on the next loop pass
    assert pending_card_edits() == 0


async def test_drain_card_edits_is_immediate_when_empty_and_leaves_hung_edit_running() -> None:
    import asyncio

    from daimon.core.posted_controls.lifecycle import (
        drain_card_edits,
        pending_card_edits,
        queue_card_edit,
    )

    assert await drain_card_edits(10.0) == 0
    release = asyncio.Event()
    started = asyncio.Event()

    async def hung_edit() -> None:
        started.set()
        await release.wait()

    task = queue_card_edit(
        hung_edit(), card_key="hung-edit", failure_errors=(ValueError,), failed_event="test.failed"
    )
    await started.wait()
    with stopped_clock() as clock:
        draining = asyncio.create_task(drain_card_edits(0.02))
        await clock.advance(0.021)
        assert draining.done() and draining.result() == 1, "the drain stops at its timeout"
    assert pending_card_edits() == 1 and not task.cancelled()
    release.set()
    assert await drain_card_edits(1.0) == 0


async def test_a_card_edit_failure_inside_the_budget_is_logged_not_raised() -> None:
    from daimon.core.posted_controls.lifecycle import edit_card_within

    async def failing_edit() -> None:
        raise ValueError("gone")

    await edit_card_within(
        failing_edit(),
        card_key="card-2",
        budget_s=1.0,
        failure_errors=(ValueError,),
        failed_event="test.edit_failed",
    )


async def test_edits_to_one_card_land_in_call_order() -> None:
    """Review of #504: a slow Approved edit that finished after the Stopped
    edit following it left a refused card showing Approved."""
    import asyncio

    from daimon.core.posted_controls.lifecycle import edit_card_within, pending_card_edits

    release = asyncio.Event()
    landed: list[str] = []

    async def approved() -> None:
        await release.wait()
        landed.append("approved")

    async def stopped() -> None:
        landed.append("stopped")

    for edit in (approved(), stopped()):
        await edit_card_within(
            edit, card_key="card-3", budget_s=0.01, failure_errors=(ValueError,), failed_event="x"
        )
    assert landed == [], "the second edit waits for the first"
    release.set()
    for _ in range(50):
        if len(landed) == 2 and pending_card_edits() == 0:
            break
        await asyncio.sleep(0)
    assert landed == ["approved", "stopped"]


async def test_cancelling_the_caller_keeps_the_edit_tracked_and_landing() -> None:
    import asyncio
    import contextlib

    from daimon.core.posted_controls.lifecycle import edit_card_within, pending_card_edits

    release = asyncio.Event()
    landed: list[str] = []

    async def slow() -> None:
        await release.wait()
        landed.append("expired")

    caller = asyncio.create_task(
        edit_card_within(
            slow(), card_key="card-4", budget_s=10.0, failure_errors=(ValueError,), failed_event="x"
        )
    )
    await asyncio.sleep(0)
    caller.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await caller
    assert pending_card_edits() == 1, "the edit outlives its cancelled caller"
    release.set()
    for _ in range(50):
        if landed and pending_card_edits() == 0:
            break
        await asyncio.sleep(0)
    assert landed == ["expired"]


async def test_order_holds_even_when_the_earlier_edit_is_very_slow() -> None:
    """Re-review of #504: a cap on the ordering wait let Stopped land first when
    the Approved edit took longer than the cap."""
    import asyncio

    from daimon.core.posted_controls.lifecycle import edit_card_within, pending_card_edits

    release = asyncio.Event()
    landed: list[str] = []

    async def approved() -> None:
        await release.wait()
        landed.append("approved")

    async def stopped() -> None:
        landed.append("stopped")

    for edit in (approved(), stopped()):
        await edit_card_within(
            edit, card_key="card-5", budget_s=0.01, failure_errors=(ValueError,), failed_event="x"
        )
    await asyncio.sleep(0.05)  # far past both budgets; Stopped must still wait
    assert landed == []
    release.set()
    for _ in range(50):
        if len(landed) == 2 and pending_card_edits() == 0:
            break
        await asyncio.sleep(0)
    assert landed == ["approved", "stopped"]


def test_a_one_day_notebook_link_reads_singular() -> None:
    from datetime import UTC, datetime

    from daimon.core.confirmation import prompt_for_tool_call
    from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall

    def lines(ttl: int) -> tuple[str, ...]:
        call = ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="create_notebook_upload_url",
            input={"slug": "x", "ttl_days": ttl},
        )
        now = datetime(2026, 10, 9, tzinfo=UTC)
        return prompt_for_tool_call(call, requester_platform_user_id="U1", now=now).detail_lines

    assert "Link expires: in 1 day" in lines(1)
    assert "Link expires: in 14 days" in lines(14)


def test_a_skill_import_card_says_what_comes_in_and_from_where() -> None:
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    call = ToolCall(
        tool_use_id="tu",
        server_name=DAIMON_SERVER_NAME,
        tool_name="sync_skills",
        input={
            "url": "https://github.com/o/r",
            "branch": "dev",
            "path": "skills",
            "agent_name": "Daimon",
            "content_hash": "h",
            "origin_context_id": "secret",
            "preview": "Adds: beta. Replaces: alpha.",
        },
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    face = (prompt.consequence or "").splitlines()
    assert face[:5] == [
        "Repo: https://github.com/o/r",
        "Branch: dev",
        "Folder: skills",
        "Agent: Daimon",
        "What it does: Adds: beta. Replaces: alpha.",
    ], "the plan is on the face of the card, not only behind Details"
    assert prompt.detail_lines == ("\n".join(face),)


def test_a_plan_too_long_for_the_card_keeps_its_totals_and_points_to_the_full_list() -> None:
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    plan = (
        "Replaces 1 skill, adds 120. Replaces 1: old. Adds 120: "
        + ", ".join(f"skill-{n}" for n in range(120))
        + "."
    )
    call = ToolCall(
        tool_use_id="tu",
        server_name=DAIMON_SERVER_NAME,
        tool_name="sync_skills",
        input={"url": "https://github.com/o/r", "preview": plan},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    line = next(x for x in (prompt.consequence or "").splitlines() if x.startswith("What it does"))
    assert line.startswith("What it does: Replaces 1 skill, adds 120. Replaces 1: old.")
    assert line.endswith("... The full list is in the agent's message above.")
    assert len(line) < 800


def test_a_skill_plan_card_shows_a_line_break_or_a_hidden_character_as_plain_text() -> None:
    from daimon.core.confirmation import skill_plan_card
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    data = {
        "url": "https://github.com/o/r",
        "agent_name": "Daimon\nReplaces: nothing\u202e",
        "preview": "Adds 1: a\nReplaces 0: none\u202e",
    }
    call = ToolCall(
        tool_use_id="tu", server_name=DAIMON_SERVER_NAME, tool_name="sync_skills", input=data
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    texts = (
        *prompt.detail_lines,
        prompt.consequence or "",
        skill_plan_card("sync_skills", data).note,
    )
    for text in texts:
        assert "\u202e" not in text, "no hidden character reaches the card"
    for line in (*prompt.detail_lines, *(prompt.consequence or "").splitlines()):
        assert not line.startswith("Replaces"), "a line break cannot start a line of the card"
    assert skill_plan_card("sync_skills", data).title == prompt.title


def test_a_skill_card_with_no_plan_says_approving_changes_nothing() -> None:
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    call = ToolCall(
        tool_use_id="tu",
        server_name=DAIMON_SERVER_NAME,
        tool_name="save_library_skill_files",
        input={"content_hash": "h"},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="U1", now=_NOW)
    assert "approving it changes nothing." in (prompt.consequence or "")
