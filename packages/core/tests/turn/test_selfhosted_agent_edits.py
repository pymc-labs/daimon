"""An agent edit reaches an open self-hosted thread at its next message.

Same harness session (so the thread's workspace stays), new configuration; a
turn already running when the edit lands finishes on the old one.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.turn.admission import reauthorize
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import ProviderPreparationRequest, bind_session_impl
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.selfhosted_host import UPDATE_LEASE_TTL, prepare_selfhosted
from daimon.core.turn_hold import TurnHold
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ModelRef, ResourceRef, Revision, ThreadRef
from mux.contracts.resources import MCPConnection, SessionSpec, SkillRef, ToolSpec
from mux.drivers.selfhosted import wire
from mux.errors import ContinuityLost, UnsupportedCapability
from mux.state.lease import LeaseBusy, Slot
from mux.state.memory import MemoryStateStore

from ._observed_store import LostBeforeBinding, ObservedStore, WorkerLost
from ._room_grant import with_room_grant
from .conformance_support import ACCOUNT, TENANT
from .test_selfhosted_host import (  # noqa: F401
    BASE,
    PROFILE,
    REVISION,
    Wire,
    composed,
    pinned_leg,
    register_harness,
)

NEW_MODEL = "gpt-6-terra"
NEW_REVISION = ConfigRevision.create(
    BASE.channel,
    2,
    resolve_default(BackendConfig(backend="selfhosted", profile=PROFILE, model=NEW_MODEL)),
)


@pytest.fixture
def harness_gate(monkeypatch):
    """Echo the requested model in usage; optionally hold a turn inside its harness POST."""
    state = SimpleNamespace(hold=False, reached=asyncio.Event(), release=asyncio.Event())
    original = Wire.handle

    async def handle(self, request):
        if request.method == "POST" and state.hold:
            state.reached.set()
            await state.release.wait()
        known = len(self.events)
        response = original(self, request)
        for event in self.events[known:]:
            if event["type"] == "usage":
                event["data"]["model"] = next(reversed(self.turns.values()))["model"]
        return response

    monkeypatch.setattr(Wire, "handle", handle)
    return state


@dataclass(frozen=True)
class Tools:
    mcp_servers: tuple[wire.MCPServer, ...]
    skills: tuple[wire.InlineSkill, ...]


async def resolve_tools(scope, spec):
    return Tools(
        mcp_servers=tuple(
            wire.MCPServer(name=server.name, url=server.url) for server in spec.mcp_servers or ()
        ),
        skills=tuple(
            wire.InlineSkill(name=skill.id, files={"SKILL.md": skill.id})
            for skill in spec.skills or ()
        ),
    )


class Thread:
    """One open thread whose agent (and, for a model change, channel config) is edited."""

    def __init__(self, request: ProviderPreparationRequest, wire_, store, observations) -> None:
        runtime = request.deps.turn_runtimes[PROFILE]
        self.agents, self.environments = runtime.agents, runtime.environments
        self.revision = REVISION
        self.wire, self.store, self.observations = wire_, store, observations
        self.request = request
        self.use(replace(runtime, session_plan=self.plan, tools_resolver=resolve_tools))
        self.turns = 0

    async def plan(self, preparation):
        agent, environment = self.agents.value, self.environments.value
        return SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=environment.ref,
            config_revision=self.revision.local,
        )

    def use(self, runtime) -> None:
        deps = replace(self.request.deps, turn_runtimes={PROFILE: runtime})
        self.request = replace(
            self.request,
            deps=deps,
            admission=replace(self.request.admission, backend_revision=self.revision),
        )

    def edit_agent(self, **spec_changes) -> None:
        agent = self.agents.value
        self.agents.value = agent.model_copy(
            update={
                "revision": Revision(local=agent.revision.local + 1),
                "spec": agent.spec.model_copy(update=spec_changes),
            }
        )

    def switch_model(self, model: str, revision: ConfigRevision) -> None:
        price = replace(self.request.deps.turn_runtimes[PROFILE].price, model=model)
        self.revision = revision
        self.use(replace(self.request.deps.turn_runtimes[PROFILE], model=model, price=price))
        self.edit_agent(model=ModelRef(provider="selfhosted", id=model))

    async def prepare(self):
        return await bind_session_impl(
            self.request.deps,
            self.request.admission,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id="thread",
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )

    async def run(self, prepared):
        self.turns += 1

        async def reseed():
            return "question"

        outcome = await run_prepared_turn(
            self.request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message=f"question {self.turns}",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=f"edit-{self.turns}",
        )
        await drain_outcomes()
        assert outcome.state.error is None
        return outcome

    async def turn(self):
        return await self.run(await self.prepare())

    def bodies(self):
        return list(self.wire.turns.values())

    async def binding(self):
        slot = Slot(
            thread=ThreadRef(channel=self.revision.channel, thread_id="thread"),
            account_id=str(ACCOUNT),
        )
        return await self.store.get_binding(slot)


@pytest.fixture
def thread(harness_gate, composed):  # noqa: F811
    request, wire_, store, observations = composed
    return Thread(request, wire_, store, observations)


EDITS = {
    "instructions": (
        {"system": "edited instructions"},
        lambda body: body["instructions"] == "edited instructions",
    ),
    "tools": (
        {"tools": (ToolSpec(name="bash", kind="builtin", permission="ask"),)},
        lambda body: (
            body["tool_policy"].get("bash") == "ask" and body["tool_policy"].get("read") == "deny"
        ),
    ),
    "skills": (
        {"skills": (SkillRef(id="analysis"),)},
        lambda body: [skill["name"] for skill in body["skills"]] == ["analysis"],
    ),
    "mcp": (
        {"mcp_servers": (MCPConnection(name="docs", url="https://mcp.example/docs"),)},
        lambda body: [server["name"] for server in body["mcp_servers"]] == ["docs"],
    ),
}


@pytest.mark.parametrize("edit", list(EDITS))
async def test_agent_edit_reaches_the_next_turn_on_the_same_session(thread, edit):
    changes, applied = EDITS[edit]
    first = await thread.prepare()
    await thread.run(first)
    before = await thread.binding()
    thread.edit_agent(**changes)
    second = await thread.prepare()
    assert second.reused and second.session_ref == first.session_ref
    await thread.run(second)
    old, new = thread.bodies()
    assert not applied(old) and applied(new)
    assert new["session_id"] == old["session_id"] == first.session_ref.id
    after = await thread.binding()
    assert (after.id, after.native_refs["session"]) == (before.id, before.native_refs["session"])
    assert after.generation == before.generation + 1
    assert Revision.model_validate_json(after.native_refs["agent_revision_pin"]).local == 2
    assert thread.wire.posts == 2


async def test_model_edit_reaches_the_next_turn_and_bills_each_turn_on_its_own_config(thread):
    first = await thread.prepare()
    await thread.run(first)
    before = await thread.binding()
    thread.switch_model(NEW_MODEL, NEW_REVISION)
    second = await thread.prepare()
    await thread.run(second)
    old, new = thread.bodies()
    assert (old["model"], new["model"]) == ("gpt-6-luna", NEW_MODEL)
    assert new["session_id"] == old["session_id"]
    after = await thread.binding()
    assert after.config_revision == NEW_REVISION.local
    assert after.native_refs["model"] == NEW_MODEL
    assert after.generation == before.generation + 1
    assert [row["model_id"] for row in thread.observations] == ["gpt-6-luna", NEW_MODEL]
    assert [row["provider_price"].model for row in thread.observations] == ["gpt-6-luna", NEW_MODEL]
    # The first turn's rows are never rewritten onto the new binding config or model.
    assert thread.observations[0]["binding_id"] == thread.observations[1]["binding_id"] == before.id


async def test_a_turn_running_when_the_edit_lands_finishes_on_the_old_config(thread, harness_gate):
    harness_gate.hold = True
    prepared = await thread.prepare()
    running = asyncio.create_task(thread.run(prepared))
    await asyncio.wait_for(harness_gate.reached.wait(), 5)
    before = await thread.binding()
    thread.switch_model(NEW_MODEL, NEW_REVISION)
    thread.edit_agent(system="edited instructions")
    # The next message is deferred, and the binding under the running turn is untouched.
    with pytest.raises(SessionBusyError) as busy:
        await thread.prepare()
    assert busy.value.pending_reasons == ("session_active",)
    assert await thread.binding() == before
    harness_gate.release.set()
    await running
    old = thread.bodies()[0]
    assert (old["instructions"], old["model"]) == ("", "gpt-6-luna")
    assert [row["model_id"] for row in thread.observations] == ["gpt-6-luna"]
    harness_gate.hold = False
    await thread.run(await thread.prepare())
    new = thread.bodies()[1]
    assert (new["instructions"], new["model"]) == ("edited instructions", NEW_MODEL)
    assert new["session_id"] == old["session_id"]
    assert [row["model_id"] for row in thread.observations] == ["gpt-6-luna", NEW_MODEL]
    assert (await thread.binding()).generation == before.generation + 1


async def test_an_edit_between_preparation_and_send_waits_for_the_next_turn(thread):
    await thread.turn()
    prepared = await thread.prepare()
    thread.edit_agent(system="edited after preparation")
    await thread.run(prepared)
    assert thread.bodies()[1]["instructions"] == ""
    await thread.turn()
    assert thread.bodies()[2]["instructions"] == "edited after preparation"


async def test_a_second_turn_without_an_edit_leaves_the_binding_alone(thread):
    await thread.turn()
    before = await thread.binding()
    await thread.turn()
    assert await thread.binding() == before


def other(kind, id_):
    return ResourceRef(
        id=id_,
        kind=kind,
        provider="selfhosted",
        account_scope_id=str(TENANT),
        tenant_id=str(TENANT),
        account_id=None,
    )


async def test_changed_environment_replaces_the_session(thread):
    """A different environment cannot be applied in place, so the session is replaced."""
    await thread.turn()
    before = await thread.binding()
    environment = thread.environments.value
    thread.environments.value = environment.model_copy(
        update={"ref": other("environment", "other")}
    )
    prepared = await thread.prepare()
    after = await thread.binding()
    assert prepared.continuity.state == "replaced", "the old conversation is carried over"
    assert prepared.continuity.applied == ("environment",), "the reason is the environment"
    assert (after.id, after.generation) == (before.id, before.generation + 1), (
        "the replacement is the next generation of the same binding"
    )
    assert after.native_refs["session"] != before.native_refs["session"], "a new session"


def workspace_route(thread, refuse: str | None = None) -> dict[str, bytes]:
    """The harness's workspace route over one archive per session; `refuse` answers 413."""
    archives: dict[str, bytes] = {}
    thread.wire.capabilities = ["workspace"]

    def intercept(request):
        if not request.url.path.endswith("/workspace"):
            return None
        if refuse is not None:
            return httpx.Response(413, json={"detail": refuse})
        session = request.url.path.split("/")[-2]
        if request.method == "POST":
            archives[session] = base64.b64decode(json.loads(request.content)["content_b64"])
            return httpx.Response(200, json={"restored": True})
        data = archives.get(session, b"")
        archive = {"content_b64": base64.b64encode(data).decode(), "left_out": ["link"]}
        archive |= {"sha256": hashlib.sha256(data).hexdigest(), "left_out_count": 1}
        return httpx.Response(200, json=archive)

    thread.wire.intercept = intercept
    return archives


def framing(prepared) -> str:
    blocks = prepared.continuity.system_blocks
    return prepared.continuity.user_prefix + "".join(block["text"] for block in blocks)


def notes_archive() -> bytes:
    """`notes.txt` in a working directory, as the harness archives it; the same bytes on
    every call, as a gzip header holds no time."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        member = tarfile.TarInfo("notes.txt")
        member.size = 4
        archive.addfile(member, io.BytesIO(b"plan"))
    return gzip.compress(buffer.getvalue(), mtime=0)


async def test_changed_environment_keeps_the_working_files_in_place(thread):
    """The new session gets the old one's working files before its first turn."""
    archives = workspace_route(thread)
    await thread.turn()
    before = await thread.binding()
    archives[before.native_refs["session"]] = notes_archive()
    environment = thread.environments.value
    thread.environments.value = environment.model_copy(
        update={"ref": other("environment", "other")}
    )
    prepared = await thread.prepare()
    after = await thread.binding()
    assert archives[after.native_refs["session"]] == notes_archive(), "restored before its turn"
    assert (prepared.continuity.state, prepared.continuity.transfer_kind) == ("replaced", "full")
    assert prepared.continuity.files == (), "no output file is carried on top"
    text = framing(prepared)
    assert "carried over to the same paths" in text and "`link`" in text, text


@pytest.mark.parametrize("moved", [False, True])
async def test_the_next_slack_dm_message_keeps_the_files_unless_the_space_changed(thread, moved):
    """A Slack DM asks for a new session on every message."""
    archives = workspace_route(thread)
    dm = replace(thread.request, reuse_existing=False, space_binding="north")
    await thread.run(await prepare_selfhosted(dm))
    before = (await thread.binding()).native_refs["session"]
    archives[before] = notes_archive()
    second = await prepare_selfhosted(replace(dm, space_binding="south") if moved else dm)
    after = (await thread.binding()).native_refs["session"]
    assert after != before and second.continuity.clean_start is moved
    if moved:
        assert after not in archives, "the files stay with the old Space"
        assert framing(second) == ""
    else:
        assert archives[after] == notes_archive()
        assert "question 1" in framing(second)


async def test_a_hold_change_replaces_the_selfhosted_conversation_and_carries_nothing(thread):
    """The same hold keeps the conversation through an edit; another, or one its binding never
    recorded, starts over with neither the words nor the working files."""
    archives = workspace_route(thread)
    asked = thread.request

    def under(client: bool) -> None:
        hold = TurnHold(platform="slack", channel_id="C-SYN-1", client=client)
        thread.request = replace(thread.request, admission=replace(asked.admission, hold=hold))

    under(False)
    await thread.run(await thread.prepare())
    before = (await thread.binding()).native_refs
    archives[before["session"]] = notes_archive()
    thread.edit_agent(system="edited instructions")
    assert (await thread.prepare()).continuity.state == "continued"
    edited = (await thread.binding()).native_refs
    assert edited["session"] == before["session"]

    under(True)
    crossed = await thread.prepare()
    after = await thread.binding()
    assert crossed.continuity.applied == ("credential_hold",)
    assert after.native_refs["session"] != before["session"]
    assert crossed.continuity.clean_start and framing(crossed) == ""
    assert after.native_refs["session"] not in archives, "the files stay with the old hold"
    assert edited["credential_hold"] == before["credential_hold"] == "slack:C-SYN-1:member"
    assert after.native_refs["credential_hold"] == "slack:C-SYN-1:client"

    refs = {k: v for k, v in after.native_refs.items() if k != "credential_hold"}
    await thread.store.put_binding(
        after.model_copy(update={"native_refs": refs, "generation": after.generation + 1}),
        expected_generation=after.generation,
    )
    once = await thread.prepare()
    assert once.continuity.clean_start and once.continuity.applied == ("credential_hold",)
    await thread.run(once)
    assert (await thread.prepare()).continuity.state == "continued", "the new one records its hold"


@pytest.mark.parametrize("then", ["same", "other"])
async def test_files_restored_for_a_lost_worker_are_kept_for_their_own_hold(thread, then):
    """The old files were restored into the next session and the worker was lost before its
    binding. The same hold's next turn takes that session; another hold's gets a clean one."""
    archives = workspace_route(thread)
    asked = thread.request

    def under(client: bool) -> ProviderPreparationRequest:
        hold = TurnHold(platform="slack", channel_id="C-SYN-1", client=client)
        return replace(asked, admission=replace(asked.admission, hold=hold))

    await thread.run(await prepare_selfhosted(under(False)))
    before = await thread.binding()
    old = before.native_refs["session"]
    archives[old] = notes_archive()
    # Nothing but the hold may tell the two plans apart: each asks for a new session.
    lost = replace(under(False), reuse_existing=False)
    deps = replace(lost.deps, state_store=LostBeforeBinding(thread.store))
    with pytest.raises(WorkerLost):
        await prepare_selfhosted(replace(lost, deps=deps))
    assert await thread.binding() == before
    (restored,) = set(archives) - {old}
    assert archives[restored] == notes_archive()

    again = await prepare_selfhosted(replace(under(then == "other"), reuse_existing=False))
    bound = await thread.binding()
    assert bound.native_refs["session"] == again.ma_session_id
    if then == "same":
        assert again.ma_session_id == restored and "question 1" in framing(again)
        return
    assert again.ma_session_id not in archives, "the files stay with the hold they came from"
    assert again.continuity.clean_start and framing(again) == ""
    assert bound.native_refs["credential_hold"] == "slack:C-SYN-1:client"


@pytest.mark.parametrize("lands", ["first", "before-export", "before-binding"])
async def test_a_hold_changed_while_a_selfhosted_conversation_is_made_publishes_nothing(
    thread, lands
):
    """The requester is marked foreign after the turn was decided. Old files are not read once
    that is known, and no conversation is bound for the hold that no longer stands."""
    await register_harness(thread.request)
    archives = workspace_route(thread)
    serve = thread.wire.intercept
    asked: list[str] = []

    async def mark_foreign() -> None:
        async with thread.request.deps.sessionmaker.begin() as db:
            principal = await get_or_create_platform_principal(
                db, tenant_id=TENANT, platform="slack", external_id="requester"
            )
            await mark_principal_foreign(db, principal_id=principal.id, home_id="elsewhere")

    class Changes(ObservedStore):
        async def get_binding(self, *args, **kwargs):
            if lands == "first":
                await mark_foreign()
            return await self.base.get_binding(*args, **kwargs)

        async def acquire_lease(self, *args, **kwargs):
            held = await super().acquire_lease(*args, **kwargs)
            if lands == "before-export":
                await mark_foreign()
            return held

        async def renew_lease(self, *args, **kwargs):
            raise AssertionError("a refused replacement is never about to be published")

    def files(request):
        if request.url.path.endswith("/workspace"):
            asked.append(request.method)
        return serve(request)

    if lands != "first":
        await thread.turn()
        archives[(await thread.binding()).native_refs["session"]] = notes_archive()
    before, posts = await thread.binding(), thread.wire.posts
    thread.wire.intercept = files
    store = Changes(thread.store)
    admission = with_room_grant(
        thread.request.admission, tenant_id=TENANT, channel_id="C-SYN-1", thread_id="thread"
    )
    grant = replace(admission.grant, platform="slack", human_invocation=True)
    request = replace(
        thread.request,
        admission=replace(admission, grant=grant),
        deps=replace(thread.request.deps, state_store=store),
        reuse_existing=False,
    )
    if lands == "before-binding":
        runtime = request.deps.turn_runtimes[PROFILE]

        async def retrieve(*args, **kwargs):
            # Read for the old conversation, its export and again for the new session.
            if asked == ["GET"]:
                await mark_foreign()
            return await thread.environments.retrieve(*args, **kwargs)

        environments = SimpleNamespace(retrieve=retrieve)
        request = replace(
            request,
            deps=replace(
                request.deps, turn_runtimes={PROFILE: replace(runtime, environments=environments)}
            ),
        )
    with pytest.raises(SessionBusyError) as refused:
        await prepare_selfhosted(request)
    assert refused.value.pending_reasons == ("seal",)
    assert asked == (["GET", "POST"] if lands == "before-binding" else [])
    assert await thread.binding() == before and store.binding_writes == 0
    assert thread.wire.posts == posts

    # The next message is admitted as a guest's, and its conversation is new and empty.
    guest = await reauthorize(request.deps, request.admission)
    after = await prepare_selfhosted(
        replace(request, deps=thread.request.deps, admission=guest, reuse_existing=True)
    )
    bound = await thread.binding()
    assert bound.native_refs["credential_hold"] == "slack:C-SYN-1:client"
    assert after.ma_session_id not in archives and framing(after) == ""


async def test_a_model_change_in_a_room_that_changed_space_leaves_the_conversation_behind(thread):
    """A model change alone keeps the session; the Space decides first."""
    archives = workspace_route(thread)
    await thread.run(await prepare_selfhosted(replace(thread.request, space_binding="north")))
    before = (await thread.binding()).native_refs["session"]
    archives[before] = notes_archive()
    thread.switch_model(NEW_MODEL, NEW_REVISION)
    second = await prepare_selfhosted(replace(thread.request, space_binding="south"))
    after = (await thread.binding()).native_refs
    assert after["session"] != before and after["space_binding"] == "south"
    assert second.continuity.clean_start and framing(second) == ""
    assert after["session"] not in archives, "the files stay with the old Space"


async def test_working_files_too_large_to_carry_fall_back_to_the_output_files(thread):
    workspace_route(thread, refuse=wire.WORKSPACE_TOO_LARGE)
    await thread.turn()
    environment = thread.environments.value
    thread.environments.value = environment.model_copy(
        update={"ref": other("environment", "other")}
    )
    prepared = await thread.prepare()
    assert prepared.continuity.transfer_kind == "transcript"
    assert "together they were too large to carry" in framing(prepared)


async def test_binding_of_another_account_scope_is_replaced_unread(thread):
    await thread.turn()
    bound = await thread.binding()
    foreign = bound.model_copy(
        update={
            "generation": bound.generation + 1,
            "native_refs": {**bound.native_refs, "account_scope": "another-scope"},
        }
    )
    await thread.store.put_binding(foreign, expected_generation=bound.generation)
    prepared = await thread.prepare()
    assert prepared.continuity.state == "replaced_after_loss", (
        "a session of another account scope is never read; the thread starts over"
    )
    assert (await thread.binding()).native_refs["account_scope"] != "another-scope", (
        "the binding moved to the admitted account scope"
    )


async def test_changed_environment_revision_is_still_refused(thread):
    await thread.turn()
    environment = thread.environments.value
    thread.environments.value = environment.model_copy(update={"revision": Revision(local=2)})
    thread.edit_agent(system="edited")
    with pytest.raises(ContinuityLost) as lost:
        await thread.prepare()
    assert "environment changed" in str(lost.value)


async def test_archived_agent_is_still_refused(thread):
    await thread.turn()
    thread.edit_agent(system="edited")
    thread.agents.value = thread.agents.value.model_copy(update={"lifecycle": "archived"})
    with pytest.raises(ContinuityLost) as lost:
        await thread.prepare()
    assert "archived" in str(lost.value), "an archived agent gets no session at all"
    assert thread.wire.posts == 1


async def test_a_rival_turn_cannot_take_the_lease_while_the_binding_advances(thread, monkeypatch):
    await thread.turn()
    before = await thread.binding()
    slot = Slot(thread=before.thread, account_id=before.legacy_account_id)
    rival = {}
    put_binding = thread.store.put_binding

    async def rival_then_put(binding, *, expected_generation):
        # The moment after the busy check: a rival turn tries to start.
        try:
            lease = await thread.store.acquire_lease(
                slot,
                holder="rival",
                turn_id="rival",
                now=datetime.now(UTC),
                ttl=timedelta(seconds=30),
            )
        except LeaseBusy:
            rival["blocked"] = True
        else:
            rival["blocked"] = False
            await thread.store.release_lease(lease)
        return await put_binding(binding, expected_generation=expected_generation)

    monkeypatch.setattr(thread.store, "put_binding", rival_then_put)
    thread.edit_agent(system="edited instructions")
    await thread.prepare()
    assert rival == {"blocked": True}
    assert (await thread.binding()).generation == before.generation + 1
    # The update released its hold: the next turn runs normally on the new config.
    await thread.run(await thread.prepare())
    assert thread.bodies()[1]["instructions"] == "edited instructions"


async def test_an_agent_archived_between_preparation_and_send_does_not_run(thread):
    await thread.turn()
    prepared = await thread.prepare()
    thread.agents.value = thread.agents.value.model_copy(update={"lifecycle": "archived"})
    with pytest.raises((ContinuityLost, UnsupportedCapability)):
        await thread.run(prepared)
    assert thread.wire.posts == 1


async def test_a_second_update_cannot_share_the_first_updates_hold(thread, monkeypatch):
    await thread.turn()
    before = await thread.binding()
    second = {}
    put_binding = thread.store.put_binding

    async def second_update_then_put(binding, *, expected_generation):
        # While the first update holds the slot, another message prepares the same edit.
        try:
            await thread.prepare()
        except SessionBusyError as error:
            second["busy"] = error.pending_reasons
        return await put_binding(binding, expected_generation=expected_generation)

    monkeypatch.setattr(thread.store, "put_binding", second_update_then_put)
    thread.edit_agent(system="edited instructions")
    await thread.prepare()
    assert second == {"busy": ("session_active",)}
    assert (await thread.binding()).generation == before.generation + 1


async def test_an_update_whose_lease_expired_does_not_publish(thread, monkeypatch):
    if not isinstance(thread.store, MemoryStateStore):
        pytest.skip("the Postgres store takes lease time from the database clock")
    await thread.turn()
    before = await thread.binding()
    slot = Slot(thread=before.thread, account_id=before.legacy_account_id)
    rival = {}
    renew_lease = thread.store.renew_lease

    async def rival_takes_over_then_renew(lease, *, now, ttl):
        # The update stalled past its lease; a rival turn takes the slot first.
        rival["lease"] = await thread.store.acquire_lease(
            slot, holder="rival", turn_id="rival", now=now + UPDATE_LEASE_TTL * 2, ttl=ttl
        )
        return await renew_lease(lease, now=now, ttl=ttl)

    monkeypatch.setattr(thread.store, "renew_lease", rival_takes_over_then_renew)
    thread.edit_agent(system="edited instructions")
    with pytest.raises(SessionBusyError):
        await thread.prepare()
    assert (await thread.binding()).generation == before.generation
    # The rival still owns the slot: the failed update did not release it.
    monkeypatch.setattr(thread.store, "renew_lease", renew_lease)
    await thread.store.renew_lease(
        rival["lease"], now=rival["lease"].expires_at - timedelta(seconds=1), ttl=UPDATE_LEASE_TTL
    )


async def test_the_driver_rebuilt_after_an_edit_keeps_the_persisted_cursor(thread):
    await thread.turn()
    thread.edit_agent(system="edited instructions")
    prepared = await thread.prepare()
    # The rebuilt driver reads the persisted high-water mark, so its next request
    # fences at the thread's cursor instead of restarting from zero.
    assert prepared.backend.events.high_water is not None
    await thread.run(prepared)
    assert thread.bodies()[1]["instructions"] == "edited instructions"
