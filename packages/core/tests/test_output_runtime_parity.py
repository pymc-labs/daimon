"""Every provider's outputs are delivered once through one sweep, then leave the listing.

Anthropic runs over the transport-level fake client, Gemini over its real driver
with a fake transport (a workspace file cannot be removed, so a ledger hides it),
self-hosted over its real driver with a fake harness, and OpenAI over its real
driver and SDK with fake HTTP responses.
"""

from __future__ import annotations

import ast
import base64
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest
import structlog
from daimon.core.headless_runner import LaneFiles
from daimon.core.output_delivery import (
    DeliverableFile,
    NoticedFiles,
    NoticeWithheld,
    OutputDeliveryDeferred,
    SkippedFile,
    render_oversize_notice,
    render_skip_notice,
    sweep_outputs,
)
from daimon.core.output_runtime import AnthropicOutputRuntime, ArtifactOutputRuntime, OutputRuntime
from daimon.core.routine_files import stage_files
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from daimon.testing.builders import file_meta
from daimon.testing.gemini_outputs import gemini_chat, gemini_outputs
from daimon.testing.workflows import make_world
from mux.contracts.ids import ModelRef, ResourceRef, Revision, Scope
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    Environment,
    EnvironmentSpec,
    SessionSpec,
)
from mux.drivers.gemini.transport import MAX_LISTED_FILES, EnvironmentListing
from mux.drivers.openai import (
    MemoryRecoveryJournal,
    MemoryUsageRevisions,
    OpenAIDriver,
    SDKTransport,
)
from mux.drivers.selfhosted import SelfHostedDriver, wire
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from openai import AsyncOpenAI
from sqlalchemy.ext.asyncio import AsyncSession

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
NOW = datetime(2026, 8, 25, 12, 0, 0, tzinfo=UTC)
STAMP = NOW.isoformat()
FILES = {"report.csv": b"a,b\n1,2\n", "notes.txt": b"hello"}


async def _no_sleep(_: float) -> None:
    return None


async def _deliver(runtime: OutputRuntime) -> dict[str, bytes]:
    got: dict[str, bytes] = {}

    async def post(file: DeliverableFile) -> None:
        got[file.filename] = file.content

    count = await sweep_outputs(runtime, post=post, sleep=_no_sleep)
    assert count == len(got), "the count is the number of files posted"
    return got


def _anthropic() -> tuple[OutputRuntime, list[str]]:
    live = {f"file_{i}": (name, body) for i, (name, body) in enumerate(FILES.items())}
    deleted: list[str] = []

    def on_list(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return list_response(
            [
                file_meta(id=id_, created_at=NOW, filename=name, size_bytes=len(body)).model_dump(
                    mode="json"
                )
                for id_, (name, body) in live.items()
            ]
        )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        live.pop(match.group(1), None)
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router = MARouter()
    router.add("GET", r"/v1/files", on_list)
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=live[match.group(1)][1]),
    )
    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    client = build_fake_anthropic(router.dispatch)
    return AnthropicOutputRuntime(client, "sesn_1", scope=SCOPE), deleted


def test_anthropic_runtime_declares_no_skipped_entries() -> None:
    runtime, _ = _anthropic()
    assert runtime.skipped_output_entries == ()


@pytest.mark.parametrize("output_file", [True, False])
async def test_gemini_workspace_rule_reaches_staging_and_chat(
    db_session: AsyncSession, output_file: bool
) -> None:
    runtime, transport = await gemini_outputs()
    files = {f".venv/lib/{n}.py": b"x" for n in range(3000)}
    if output_file:
        files["outputs/report.csv"] = b"ok"
    transport.leave("e1", files, (".venv/bin/python",))
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    expected = ["outputs/report.csv"] if output_file else []
    assert [file.filename for file in staged] == expected and notes == []
    posted: list[str] = []
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert posted == expected and skipped == []


async def test_gemini_chat_caps_files_and_names_skipped_link_once() -> None:
    runtime, transport = await gemini_outputs()
    transport.leave(
        "e1",
        {f"outputs/file-{n:02}.csv": b"x" for n in range(25)},
        ("outputs/linked.csv",),
    )
    posted: list[str] = []
    skipped: list[SkippedFile] = []
    noticed = NoticedFiles()

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, noticed=noticed, sleep=_no_sleep)
    assert len(posted) == 10
    assert {file.reason for file in skipped} == {"count", "link"}
    assert len(skipped) == 2
    await sweep_outputs(runtime, post=post, on_skip=on_skip, noticed=noticed, sleep=_no_sleep)
    assert len(posted) == 20
    assert sum(file.reason == "count" for file in skipped) == 2
    assert sum(file.reason == "link" for file in skipped) == 1


async def test_gemini_chat_counts_deferred_offers_and_notices_once() -> None:
    runtime, transport = await gemini_outputs()
    transport.leave("e1", {f"outputs/file-{n:02}.csv": b"x" for n in range(12)})
    offered: list[str] = []
    skipped: list[SkippedFile] = []

    async def offer(file: DeliverableFile) -> None:
        offered.append(file.filename)
        if len(offered) > 5:
            raise OutputDeliveryDeferred("waiting for consent")

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    posted = await sweep_outputs(runtime, post=offer, on_skip=on_skip, sleep=_no_sleep)
    assert posted == 5
    assert len(offered) == 10
    assert [file.reason for file in skipped] == ["count"]


async def _reply(
    runtime: OutputRuntime, noticed: NoticedFiles | None = None, *, max_bytes: int = 1000
) -> tuple[list[str], list[SkippedFile]]:
    posted: list[str] = []
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(
        runtime,
        post=post,
        on_skip=on_skip,
        sleep=_no_sleep,
        noticed=noticed,
        max_bytes=max_bytes,
    )
    return posted, skipped


async def test_files_held_back_by_the_outputs_folder_are_not_the_next_replys_news() -> None:
    runtime, transport = await gemini_outputs()
    work = {"scratch.py": b"x", "data/raw.json": b"{}"}
    transport.leave("e1", {"outputs/report.csv": b"ok", **work}, ("linked.csv",))
    noticed = NoticedFiles()
    assert await _reply(runtime, noticed) == (["outputs/report.csv"], [])
    assert await _reply(runtime, noticed) == ([], [])
    transport.leave(
        "e1",
        {"outputs/report.csv": b"ok", **work, "analysis.csv": b"new", "scratch.py": b"changed"},
    )
    assert await _reply(runtime) == (["analysis.csv", "scratch.py"], [])


async def test_a_file_the_caller_never_takes_holds_nothing_back() -> None:
    """Agent chat keeps charts only: a table in the outputs folder must not hide them."""
    runtime, transport = await gemini_outputs()
    transport.leave("e1", {"outputs/data.csv": b"1", "chart.png": b"p"})
    kept: list[str] = []

    async def keep(file: DeliverableFile) -> None:
        kept.append(file.filename)

    def charts(names: Sequence[str]) -> list[int]:
        return [index for index, name in enumerate(names) if name.endswith(".png")]

    await sweep_outputs(runtime, post=keep, order=charts, sleep=_no_sleep)
    assert kept == ["chart.png"]


async def test_only_a_file_that_can_be_sent_holds_work_files_back() -> None:
    runtime, transport = await gemini_outputs()
    noticed = NoticedFiles()
    transport.leave("e1", {"outputs/big.csv": b"x" * 20, "one.csv": b"1"}, ("outputs/linked.csv",))
    posted, skipped = await _reply(runtime, noticed, max_bytes=10)
    assert posted == ["one.csv"] and [file.reason for file in skipped] == ["link", "oversize"]
    transport.leave(
        "e1",
        {"outputs/big.csv": b"x" * 20, "one.csv": b"1", "two.csv": b"2"},
        ("outputs/linked.csv",),
    )
    assert await _reply(runtime, noticed, max_bytes=10) == (["two.csv"], [])


async def test_a_reply_names_all_its_links_in_one_notice() -> None:
    runtime, transport = await gemini_outputs()
    names = [f"link-{n:03}" for n in range(300)]
    transport.leave("e1", {}, tuple(names))
    noticed = NoticedFiles()
    _, skipped = await _reply(runtime, noticed)
    assert [file.entries for file in skipped] == [_links(*names)]
    assert render_skip_notice(skipped[0]) == (
        "`link-000`, `link-001`, `link-002` and 297 more could not be sent because they were "
        "not plain files. Ask me to save them as regular files."
    )
    assert await _reply(runtime, noticed) == ([], [])


async def test_a_later_step_of_a_lane_gets_its_own_work_file(db_session: AsyncSession) -> None:
    runtime, transport = await gemini_outputs()
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    transport.leave("e1", {"outputs/report.csv": b"ok", "scratch.py": b"x"})
    first, _ = await stage_files(world.sm, runtime, tenant_id=world.tenant_id, step=True)
    assert [file.filename for file in first] == ["outputs/report.csv"]

    async def keep(keys: frozenset[str]) -> None:
        del keys

    lane = LaneFiles(take=keep)
    await lane.snapshot(runtime)
    transport.leave("e1", {"outputs/report.csv": b"ok", "scratch.py": b"x", "analysis.csv": b"new"})
    second, notes = await stage_files(
        world.sm, runtime, tenant_id=world.tenant_id, step=True, earlier=lane.keys
    )
    assert [file.filename for file in second] == ["analysis.csv"] and notes == []


async def test_a_file_over_the_cap_never_hides_the_next_turns_work_file() -> None:
    """Turn one leaves an eleventh file behind. Turn two still delivers the file it made."""
    chat = await gemini_chat()
    old = {f"outputs/f{n:02}.csv": b"x" for n in range(11)}
    await chat.turn(old)
    posted, skipped = await _reply(chat.runtime)
    assert len(posted) == 10 and [file.reason for file in skipped] == ["count"]
    await chat.turn({**old, "analysis.csv": b"new"})
    assert await _reply(chat.runtime) == (["analysis.csv", "outputs/f10.csv"], [])


async def _refuse(file: DeliverableFile) -> None:
    raise RuntimeError("upload failed")


@pytest.mark.parametrize(
    "seen_late", [False, True], ids=["listed at once", "first seen a turn late"]
)
async def test_work_files_past_the_limit_never_reach_a_later_reply(seen_late: bool) -> None:
    chat = await gemini_chat()
    work = {f"f{n:02}.csv": b"x" for n in range(35)}
    await chat.turn(work)
    if seen_late:
        await chat.turn(work)
    posted, skipped = await _reply(chat.runtime)
    assert len(posted) == 10 and [file.reason for file in skipped] == ["count"]
    await chat.turn(work, tools=False)
    assert await _reply(chat.runtime) == ([], [])
    await chat.turn({**work, "outputs/report.csv": b"ok"})
    assert await _reply(chat.runtime) == (["outputs/report.csv"], [])


async def test_files_of_the_outputs_folder_past_the_limit_come_when_the_person_asks_as_told() -> (
    None
):
    """They are in the folder already, and a reply that runs no tool sends nothing."""
    chat = await gemini_chat()
    shared = {f"outputs/f{n:02}.csv": b"x" for n in range(12)}
    await chat.turn(shared)
    posted, [notice] = await _reply(chat.runtime)
    assert render_skip_notice(notice) == (
        "This reply can send at most 10 files. "
        "The others are saved: ask me to list `outputs/`, and I'll send more with that reply."
    )
    await chat.turn(shared)
    rest, notices = await _reply(chat.runtime)
    assert sorted(posted + rest) == sorted(shared) and notices == []


async def test_one_notice_covers_both_kinds_of_file_past_the_limit() -> None:
    chat = await gemini_chat()
    shared = {f"outputs/f{n:02}.csv": b"x" for n in range(12)}
    await chat.turn(shared)
    first, _ = await _reply(chat.runtime)
    work = {f"w{n:02}.csv": b"x" for n in range(12)}
    await chat.turn({**shared, **work})
    second, [notice] = await _reply(chat.runtime)
    assert render_skip_notice(notice) == (
        "This reply can send at most 10 files. "
        "Some others are saved: ask me to list `outputs/`, and I'll send more with that reply. "
        "Ask me to put any other file you need there."
    )
    cut = [name for name in work if name not in second]
    assert len(second) == 10 and len(cut) == 2, "this turn's files go first"
    await chat.turn({**shared, **work, f"outputs/{cut[0]}": b"x"})
    third, notices = await _reply(chat.runtime)
    waited = [name for name in shared if name not in first]
    assert sorted(third) == sorted([*waited, f"outputs/{cut[0]}"]) and notices == []


@pytest.mark.parametrize("swept", [False, True], ids=["no sweep between", "a sweep between"])
@pytest.mark.parametrize("moved", [False, True], ids=["copied", "moved"])
async def test_a_file_the_limit_left_out_arrives_once_it_is_put_in_the_outputs_folder(
    moved: bool, swept: bool
) -> None:
    """What the notice of ten says to ask for, also after a turn that ran no tool."""
    chat = await gemini_chat()
    work = {f"f{n:02}.csv": b"x" for n in range(35)}
    await chat.turn(work)
    assert "f20.csv" not in (await _reply(chat.runtime))[0]
    await chat.turn(work, tools=False)
    if swept:
        assert await _reply(chat.runtime) == ([], [])
    kept = {name: data for name, data in work.items() if not moved or name != "f20.csv"}
    await chat.turn({**kept, "outputs/f20.csv": b"x"})
    assert await _reply(chat.runtime) == (["outputs/f20.csv"], [])


@pytest.mark.parametrize(
    "error", [RuntimeError("failed"), NoticeWithheld(), None], ids=["failed", "withheld", "no way"]
)
async def test_work_files_past_the_limit_stay_when_nobody_was_told(error: Exception | None) -> None:
    chat = await gemini_chat()
    await chat.turn({f"f{n:02}.csv": b"x" for n in range(13)})

    async def post(file: DeliverableFile) -> None:
        pass

    async def fails(file: SkippedFile) -> None:
        raise error

    on_skip = None if error is None else fails
    assert await sweep_outputs(chat.runtime, post=post, on_skip=on_skip, sleep=_no_sleep) == 10
    assert await _reply(chat.runtime) == (["f10.csv", "f11.csv", "f12.csv"], [])


async def test_a_file_put_in_the_outputs_folder_is_checked_before_any_work_file(
    db_session: AsyncSession,
) -> None:
    """What the listing-limit notice says to ask for works, whatever the folders are called."""
    chat = await gemini_chat(page_limit=2, max_pages=2)
    work = {f"a/{n}.csv": b"x" for n in range(9)}
    await chat.turn({**work, "outputs/8.csv": b"x"})
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, _ = await stage_files(world.sm, chat.runtime, tenant_id=world.tenant_id)
    assert [file.filename for file in staged] == ["outputs/8.csv"]
    assert (await _reply(chat.runtime))[0] == ["outputs/8.csv"]


async def test_a_failed_upload_never_hides_the_next_turns_work_file() -> None:
    chat = await gemini_chat()
    await chat.turn({"outputs/report.csv": b"ok"})
    assert await sweep_outputs(chat.runtime, post=_refuse, sleep=_no_sleep) == 0
    await chat.turn({"outputs/report.csv": b"ok", "analysis.csv": b"new"})
    assert await _reply(chat.runtime) == (["analysis.csv", "outputs/report.csv"], [])


async def test_a_carried_over_work_file_is_not_hidden_by_a_newer_outputs_file() -> None:
    chat = await gemini_chat()
    await chat.turn({"old.csv": b"x"})
    await sweep_outputs(chat.runtime, post=_refuse, sleep=_no_sleep)
    await chat.turn({"old.csv": b"x", "outputs/report.csv": b"ok", "scratch.py": b"x"})
    assert await _reply(chat.runtime) == (["outputs/report.csv", "old.csv"], [])
    assert await _reply(chat.runtime) == ([], []), "this turn's own scratch file stays out"


async def test_a_backlog_never_takes_a_new_files_place_in_the_reply() -> None:
    chat = await gemini_chat()
    old = {f"outputs/f{n:02}.csv": b"x" for n in range(30)}
    await chat.turn(old)
    await _reply(chat.runtime)
    await chat.turn({**old, "zeta.csv": b"new"})
    posted, _ = await _reply(chat.runtime)
    assert posted[0] == "zeta.csv" and len(posted) == 10


async def test_a_turn_that_was_never_listed_hides_nothing_and_is_not_hidden() -> None:
    """A quick follow-up or a failed listing leaves turn one's files unseen until turn two:
    nobody can tell which turn made them, so all of them are sent."""
    chat = await gemini_chat()
    await chat.turn({"outputs/report.csv": b"ok"})
    await chat.turn({"outputs/report.csv": b"ok", "analysis.csv": b"new"})
    assert await _reply(chat.runtime) == (["outputs/report.csv", "analysis.csv"], [])
    chat = await gemini_chat()
    await chat.turn({"data.csv": b"1"})
    await chat.turn({"data.csv": b"1", "outputs/report.csv": b"ok"})
    assert await _reply(chat.runtime) == (["outputs/report.csv", "data.csv"], [])


async def test_a_turn_without_tools_leaves_the_next_turns_choice_alone() -> None:
    """Chats list files only after a turn that used tools; the others made none."""
    chat = await gemini_chat()
    await chat.turn({}, tools=False)
    await chat.turn({"outputs/report.csv": b"ok", "scratch.py": b"x"})
    assert await _reply(chat.runtime) == (["outputs/report.csv"], [])


async def test_only_a_file_of_the_outputs_folder_that_arrived_settles_the_rest() -> None:
    """An older file goes out while this turn's own report fails: the work files stay listed."""
    chat = await gemini_chat()
    await chat.turn({"old.csv": b"x"})
    await sweep_outputs(chat.runtime, post=_refuse, sleep=_no_sleep)
    await chat.turn({"old.csv": b"x", "outputs/report.csv": b"ok", "analysis.csv": b"new"})

    async def fails_report(file: DeliverableFile) -> None:
        if file.filename == "outputs/report.csv":
            raise RuntimeError("upload failed")

    assert await sweep_outputs(chat.runtime, post=fails_report, sleep=_no_sleep) == 1
    listed = {item.filename for item in await chat.runtime.list_outputs()}
    assert listed == {"outputs/report.csv", "analysis.csv"}


async def test_only_a_file_the_reply_could_send_brings_the_notice_of_ten(
    db_session: AsyncSession,
) -> None:
    """Behind ten files: one too large names itself; an empty one and a bundle say nothing."""
    chat = await gemini_chat()
    ten = {f"outputs/f{n:02}.csv": b"x" for n in range(10)}
    behind = {"outputs/z.bin": b"x" * 20, "outputs/z.csv": b"", "outputs/daimon-handoff-1.gz": b"b"}
    await chat.turn({**ten, **behind})
    noticed = NoticedFiles()
    posted, skipped = await _reply(chat.runtime, noticed, max_bytes=10)
    assert len(posted) == 10
    assert [(file.reason, file.filename) for file in skipped] == [("oversize", "outputs/z.bin")]
    await chat.turn({**behind, **{f"outputs/g{n:02}.csv": b"x" for n in range(10)}})
    posted, skipped = await _reply(chat.runtime, noticed, max_bytes=10)
    assert len(posted) == 10 and skipped == [], "nor does it on a later reply"

    chat = await gemini_chat()
    await chat.turn({**ten, "outputs/x.csv": b"x", "outputs/z.bin": b"x" * (MAX_UPLOAD_BYTES + 1)})
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, chat.runtime, tenant_id=world.tenant_id)
    assert len(staged) == 10 and len(notes) == 2
    assert any("`outputs_z.bin`" in note for note in notes), "a routine names it too"


async def test_an_excluded_file_is_never_dismissed_and_holds_nothing_back(
    db_session: AsyncSession,
) -> None:
    """A transfer bundle belongs to the machinery that made it, wherever it sits."""
    bundle = "daimon-handoff-1.tar.gz"
    chat = await gemini_chat()
    await chat.turn({"outputs/report.csv": b"ok", bundle: b"b"})
    assert await _reply(chat.runtime) == (["outputs/report.csv"], [])
    assert [item.filename for item in await chat.runtime.list_outputs()] == [bundle]

    chat = await gemini_chat()
    await chat.turn({f"outputs/{bundle}": b"b", "analysis.csv": b"new"})
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, chat.runtime, tenant_id=world.tenant_id)
    assert [file.filename for file in staged] == ["analysis.csv"] and notes == []
    assert await _reply(chat.runtime) == (["analysis.csv"], [])


async def test_a_workspace_full_of_links_keeps_other_sessions_notices() -> None:
    """A conda or Node install holds thousands of links. Naming them must not make another
    conversation repeat a notice it already gave, nor repeat its own."""
    noticed = NoticedFiles()
    other = await gemini_chat()
    await other.turn({"outputs/big.csv": b"x" * 20})
    assert len((await _reply(other.runtime, noticed, max_bytes=10))[1]) == 1
    chat = await gemini_chat()
    links = tuple(f"miniconda3/lib/lib{n}.so" for n in range(5000))
    await chat.turn({}, links)
    assert len((await _reply(chat.runtime, noticed))[1]) == 1
    assert await _reply(chat.runtime, noticed) == ([], [])
    assert await _reply(other.runtime, noticed, max_bytes=10) == ([], [])
    await chat.turn({"outputs/report.csv": b"ok"}, links)
    assert await _reply(chat.runtime, noticed) == (["outputs/report.csv"], [])
    await chat.turn({"outputs/report.csv": b"ok"}, (*links, "outputs/new.csv"))
    _, skipped = await _reply(chat.runtime, noticed)
    assert [file.entries for file in skipped] == [_links("outputs/new.csv")]


async def test_an_empty_file_is_neither_sent_nor_named_and_arrives_once_it_has_content() -> None:
    chat, noticed = await gemini_chat(), NoticedFiles()
    await chat.turn({"outputs/log.txt": b"", "pkg/__init__.py": b""})
    assert await _reply(chat.runtime, noticed) == ([], [])
    await chat.turn({"outputs/log.txt": b"done", "pkg/__init__.py": b""})
    assert await _reply(chat.runtime, noticed) == (["outputs/log.txt"], [])


async def test_a_step_whose_lane_could_not_be_listed_keeps_its_own_file(
    db_session: AsyncSession,
) -> None:
    """The listing before the step failed: an earlier step's file may be taken again, but
    must not hide the file this step made."""
    chat = await gemini_chat()
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    await chat.turn({"outputs/report.csv": b"ok"})
    await stage_files(world.sm, chat.runtime, tenant_id=world.tenant_id, step=True)

    async def keep(keys: frozenset[str]) -> None:
        del keys

    lane = LaneFiles(take=keep)
    chat.transport.workspaces["e1"] = ProviderError("upstream", retryable=True)
    await lane.snapshot(chat.runtime)
    await chat.turn({"outputs/report.csv": b"ok", "analysis.csv": b"new"})
    staged, _ = await stage_files(
        world.sm, chat.runtime, tenant_id=world.tenant_id, step=True, earlier=lane.keys
    )
    assert [file.filename for file in staged] == ["analysis.csv", "outputs/report.csv"]


async def test_a_steps_second_turn_still_leaves_its_scratch_files_out(
    db_session: AsyncSession,
) -> None:
    """A step may take several turns; its outputs folder decides for all of them."""
    chat = await gemini_chat()
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    files = {"outputs/report.csv": b"ok", "scratch.py": b"x"}
    for _ in range(2):
        await chat.turn(files)
        staged, _ = await stage_files(world.sm, chat.runtime, tenant_id=world.tenant_id, step=True)
        assert [file.filename for file in staged] == ["outputs/report.csv"]


def _links(*paths: str) -> tuple[tuple[str, str], ...]:
    return tuple((path, "other") for path in paths)


async def test_plain_work_file_reaches_staging_and_chat(db_session: AsyncSession) -> None:
    runtime, transport = await gemini_outputs()
    transport.leave("e1", {"report.csv": b"ok"}, ("linked.csv",))
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    assert [file.filename for file in staged] == ["report.csv"]
    assert notes == [
        "`linked.csv` could not be sent because it was not a plain file. "
        "Ask me to save it as a regular file."
    ]
    assert await _deliver(runtime) == {"report.csv": b"ok"}
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        pass

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert [(file.filename, file.reason) for file in skipped] == [("linked.csv", "link")]


async def test_artifact_listing_names_its_page_bound(db_session: AsyncSession) -> None:
    runtime, transport = await gemini_outputs(page_limit=2, max_pages=2)
    transport.leave("e1", {f"outputs/file-{n}.csv": b"x" for n in range(5)})
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    assert len(staged) == 4
    assert (
        "I could check only the first 4 files. If one is missing, ask me to put it in `outputs/`."
    ) in notes
    skipped: list[SkippedFile] = []

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    async def post(file: DeliverableFile) -> None:
        pass

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert [file.reason for file in skipped] == ["listing_limit"]


async def test_a_workspace_too_large_to_list_sends_its_outputs_and_says_so() -> None:
    """The provider's own listing stopped, not ours: the same notice, never silence."""
    chat = await gemini_chat()
    clutter = {f"node_modules/{n}.js": 1 for n in range(MAX_LISTED_FILES)}
    await chat.turn({**clutter, "outputs/report.csv": b"ok"})
    with structlog.testing.capture_logs() as logs:
        posted, [notice] = await _reply(chat.runtime, NoticedFiles())
    assert posted == ["outputs/report.csv"]
    assert [entry["event"] for entry in logs][:2] == [
        "output_delivery.listing",
        "output_delivery.listed",
    ]
    assert render_skip_notice(notice) == (
        f"I could check only the first {MAX_LISTED_FILES:,} files. "
        "If one is missing, ask me to put it in `outputs/`."
    )


async def test_a_listing_that_checked_nothing_does_not_count_to_zero() -> None:
    """Its very first page was over the cap; `outputs/` alone could be listed."""
    chat = await gemini_chat()
    await chat.turn({"outputs/report.csv": b"ok"})
    listed = chat.transport.list_files

    async def capped(environment_id: str, path: str) -> EnvironmentListing:
        if path == "workspace":
            return EnvironmentListing((), stopped=True)
        return await listed(environment_id, path)

    vars(chat.transport)["list_files"] = capped
    posted, [notice] = await _reply(chat.runtime, NoticedFiles())
    assert posted == ["outputs/report.csv"]
    assert render_skip_notice(notice) == (
        "I could not check every file. If one is missing, ask me to put it in `outputs/`."
    )


async def test_listing_limit_notice_failure_keeps_sending_files() -> None:
    runtime, transport = await gemini_outputs(page_limit=2, max_pages=2)
    transport.leave("e1", {f"outputs/file-{n}.csv": b"x" for n in range(5)})
    posted: list[str] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def broken_notice(file: SkippedFile) -> None:
        raise RuntimeError("notice unavailable")

    await sweep_outputs(runtime, post=post, on_skip=broken_notice, sleep=_no_sleep)
    assert posted == [f"outputs/file-{n}.csv" for n in range(4)]


async def test_a_withheld_notice_is_no_failure_and_a_later_reply_shows_it() -> None:
    runtime, transport = await gemini_outputs(page_limit=2, max_pages=1)
    transport.leave("e1", {f"outputs/{n}.csv": b"x" for n in range(5)}, ("outputs/linked.csv",))
    noticed = NoticedFiles()

    async def post(file: DeliverableFile) -> None:
        pass

    async def withheld(file: SkippedFile) -> None:
        raise NoticeWithheld

    with structlog.testing.capture_logs() as logs:
        await sweep_outputs(runtime, post=post, on_skip=withheld, noticed=noticed, sleep=_no_sleep)
    assert not [entry for entry in logs if entry["log_level"] == "warning"]
    _, skipped = await _reply(runtime, noticed)
    assert [file.reason for file in skipped] == ["listing_limit", "link"]


async def test_gemini_runtime_keeps_plain_output_and_reports_skipped_link() -> None:
    runtime, transport = await gemini_outputs()
    transport.leave("e1", {"outputs/report.csv": b"data"}, ("outputs/linked.csv", "work.csv"))
    assert [item.filename for item in await runtime.list_outputs()] == ["outputs/report.csv"]
    assert isinstance(runtime, ArtifactOutputRuntime)
    assert runtime.skipped_output_entries == _links("outputs/linked.csv", "work.csv")


class _Record:
    """An agent or environment port that only answers `retrieve`."""

    def __init__(self, value: Agent | Environment) -> None:
        self.value = value

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent | Environment:
        return self.value


class _SelfHostedHarness:
    """The harness output routes over files the agent saved in its workspace."""

    def __init__(self, *, legacy: bool = False) -> None:
        self.saved = dict(FILES)
        self.legacy = legacy
        self.listed_size: dict[str, int] = {}
        self.listing_max = 500
        self.reads = 0

    def _ids(self) -> dict[str, str]:
        return {wire.output_id(path, f"1-{len(body)}-1"): path for path, body in self.saved.items()}

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.legacy:
            return httpx.Response(404, json={"detail": "Not Found"})
        tail = request.url.path.split("/outputs", 1)[1].strip("/").split("/")
        ids = self._ids()
        if tail == [""]:
            listed = [
                {
                    "id": key,
                    "path": path,
                    "size_bytes": self.listed_size.get(path, len(self.saved[path])),
                    "modified_at": STAMP,
                }
                for key, path in ids.items()
            ]
            cut = len(listed) > self.listing_max
            return httpx.Response(
                200, json={"outputs": listed[: self.listing_max], "truncated": cut}
            )
        path = ids[tail[0]]
        if tail[1:] == ["delete"]:
            del self.saved[path]
            return httpx.Response(200, json={"deleted": True, "id": tail[0]})
        self.reads += 1
        body = base64.b64encode(self.saved[path]).decode()
        return httpx.Response(
            200, json={"id": tail[0], "size_bytes": len(self.saved[path]), "content_b64": body}
        )


async def _selfhosted(client: httpx.AsyncClient) -> OutputRuntime:
    def ref(kind: str) -> ResourceRef:
        return ResourceRef(
            provider="selfhosted", kind=kind, id=kind, account_scope_id="t", tenant_id="t"
        )

    spec = AgentSpec(name="a", model=ModelRef(provider="selfhosted", id="model"))
    agent = Agent(ref=ref("agent"), revision=Revision(local=1), spec=spec, created_at=NOW)
    env = Environment(
        ref=ref("environment"),
        revision=Revision(local=1),
        spec=EnvironmentSpec(name="e", execution="self_hosted"),
        created_at=NOW,
    )
    driver = SelfHostedDriver(
        DirectTransport(client, base_url="https://harness", token="token"),
        account_scope_id="t",
        agents=cast(Agents, _Record(agent)),
        environments=cast(Environments, _Record(env)),
        authorization=lambda scope, kind, id_: scope == SCOPE,
        model="model",
    )
    session = await driver.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=env.ref,
            config_revision=1,
        ),
        key="session",
    )
    return ArtifactOutputRuntime(driver.artifacts, session.ref, scope=SCOPE)


async def test_anthropic_outputs_are_delivered_once_then_deleted() -> None:
    runtime, deleted = _anthropic()
    assert await _deliver(runtime) == FILES, "every file is posted with its bytes"
    assert sorted(deleted) == ["file_0", "file_1"], "each posted file is deleted"
    assert await _deliver(runtime) == {}, "nothing is delivered twice"


async def test_openai_delivers_outputs_from_every_page_once() -> None:
    expected = {f"report-{i}.txt": str(i).encode() for i in range(105)}
    live = dict(expected)
    pages: list[tuple[int, str | None]] = []
    session_path = "/v1/agents/sessions/s"

    def record(name: str) -> dict[str, str | int]:
        return {
            "id": name,
            "session_id": "s",
            "turn_id": "turn",
            "path": f"/mnt/data/{name}",
            "size_bytes": len(live[name]),
            "created_at": int(NOW.timestamp()),
        }

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == session_path:
            return httpx.Response(200, json={"id": "s"})
        suffix = path.removeprefix(session_path + "/artifacts")
        if suffix == "":
            limit = int(request.url.params["limit"])
            assert 0 < limit <= 100
            after = request.url.params.get("after")
            pages.append((limit, after))
            names = list(live)
            start = names.index(after) + 1 if after is not None else 0
            batch = names[start : start + limit]
            return httpx.Response(
                200,
                json={
                    "data": [record(name) for name in batch],
                    "has_more": start + len(batch) < len(names),
                    "last_id": batch[-1] if batch else None,
                },
            )
        name, _, content = suffix.strip("/").partition("/")
        if request.method == "DELETE":
            del live[name]
            return httpx.Response(200, json={"id": name, "deleted": True})
        if content == "content":
            return httpx.Response(200, content=live[name])
        return httpx.Response(200, json=record(name))

    http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    async with AsyncOpenAI(api_key="test", http_client=http) as sdk:
        driver = OpenAIDriver(
            SDKTransport(sdk),
            account_scope_id="a",
            journal=MemoryRecoveryJournal(),
            usage_revisions=MemoryUsageRevisions(),
            authorization=lambda scope, kind, id_: scope == SCOPE,
        )
        session = ResourceRef(
            provider="openai",
            kind="session",
            id="s",
            account_scope_id="a",
            tenant_id="t",
            account_id="a",
        )
        runtime = ArtifactOutputRuntime(driver.artifacts, session, scope=SCOPE)
        short = ArtifactOutputRuntime(driver.artifacts, session, scope=SCOPE, max_pages=1)
        assert len(await short.list_outputs()) == 100
        assert short.listing_limit == 100, "the number checked, not the number asked for"
        pages.clear()
        assert await _deliver(runtime) == expected
        assert pages == [(100, None), (100, "report-99.txt")]
        assert live == {}
        assert await _deliver(runtime) == {}
        live.update(expected)
        first, [notice] = await _reply(short)
        assert render_skip_notice(notice) == (
            "I could check only the first 100 files. If one is still missing after these, "
            "ask me to list `outputs/`, and I'll check for more."
        ), "it lists that folder alone, so putting a file there changes nothing"
        rest, notices = await _reply(short)
        assert sorted(first + rest) == sorted(expected) and notices == []


async def test_selfhosted_outputs_are_delivered_once_then_deleted() -> None:
    """Files a self-hosted agent saves reach the reply, then leave its workspace."""
    harness = _SelfHostedHarness()
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        assert await _deliver(runtime) == FILES, "every saved file is posted with its bytes"
        assert harness.saved == {}, "each posted file is deleted from the workspace"
        assert await _deliver(runtime) == {}, "nothing is delivered twice"


async def test_selfhosted_outputs_when_harness_predates_files_then_reply_unaffected() -> None:
    """A harness without the output routes delivers no files and raises nothing."""
    harness = _SelfHostedHarness(legacy=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        assert await _deliver(runtime) == {}, "an old harness delivers nothing"
    assert harness.saved == FILES, "nothing is deleted on an old harness"


async def test_selfhosted_output_when_over_harness_limit_then_noticed_once_and_never_read() -> None:
    """A file the harness will not hand over is announced once, never fetched or retried."""
    harness = _SelfHostedHarness()
    harness.saved = {"big.bin": b"x"}
    harness.listed_size = {"big.bin": wire.OUTPUT_FILE_MAX_BYTES + 1}
    skipped: list[SkippedFile] = []
    noticed = NoticedFiles()

    async def post(file: DeliverableFile) -> None:
        raise AssertionError(f"posted {file.filename}")

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        for _ in range(2):
            await sweep_outputs(
                runtime,
                post=post,
                on_skip=on_skip,
                noticed=noticed,
                sleep=_no_sleep,
                max_bytes=200 * 1024 * 1024,
            )
    assert harness.reads == 0, "a file over the harness limit is never downloaded"
    assert [file.filename for file in skipped] == ["big.bin"], "announced once"
    notice = render_oversize_notice(skipped[0], max_bytes=200 * 1024 * 1024)
    assert "over the 32 MB upload limit" in notice, f"the harness limit is quoted: {notice}"


async def test_selfhosted_outputs_past_the_harness_listing_are_named_then_sent() -> None:
    """The harness lists so many files and no more: the reply says so, the next has the rest."""
    harness = _SelfHostedHarness()
    harness.saved = {f"file-{n}.csv": b"x" for n in range(5)}
    harness.listing_max = 3
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        first, [notice] = await _reply(runtime)
        assert render_skip_notice(notice).startswith("I could check only the first 3 files.")
        rest, notices = await _reply(runtime)
    assert sorted(first + rest) == [f"file-{n}.csv" for n in range(5)]
    assert notices == []


async def test_gemini_outputs_are_delivered_once_then_ledgered() -> None:
    runtime, transport = await gemini_outputs()
    assert await _deliver(runtime) == FILES, "every file is posted with its bytes"
    assert await _deliver(runtime) == {}, "the ledger hides delivered workspace files"
    transport.leave("e1", {**FILES, "notes.txt": b"edited"})
    assert await _deliver(runtime) == {"notes.txt": b"edited"}, (
        "a rewritten file is delivered again"
    )


_ALLOWED = {"output_delivery.py", "output_ports_compat.py", "output_runtime.py"}


def test_no_module_sweeps_or_lists_files_outside_the_runtime_layer() -> None:
    root = Path(__file__).resolve().parents[2]
    offenders: list[str] = []
    for path in root.glob("*/**/daimon/**/*.py"):
        if path.name in _ALLOWED or "tests" in path.parts or ".venv" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Attribute) and node.attr in {"sweep_session_outputs"}:
                offenders.append(f"{path}:{node.lineno}")
            if isinstance(node, ast.Name) and node.id == "sweep_session_outputs":
                offenders.append(f"{path}:{node.lineno}")
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "list"
                and isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr == "files"
            ):
                offenders.append(f"{path}:{node.lineno}")
    assert not offenders, f"output files go through the output runtime: {offenders}"
