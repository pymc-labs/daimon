"""A lead intake workflow's scan and apply steps, run by Daimon as the workflow's owner."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.core import lead_intake_workflow as flow
from daimon.core._models import (
    LeadMailboxMessageRecord,
    LeadMailboxScanRecord,
    WorkflowDelivery,
    WorkflowRun,
)
from daimon.core.authz import AgentRef
from daimon.core.config import DiscordSettings
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, LeadDraft, LeadSource
from daimon.core.lead_intake_access import NativeChannel
from daimon.core.lead_intake_notices import due_lead_notices
from daimon.core.lead_intake_service import EffectRequest, IntakeService, VerifiedSource
from daimon.core.membership import Membership
from daimon.core.stores import identity
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.workflows import engine, runs
from daimon.core.workflows.action_step import ActionStepExecutor, ToolFailed
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import parse_spec
from daimon.testing.workflows import NOW, World, make_world
from pydantic import SecretStr
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

OWNER = "111111111111111111"
FLOW: dict[str, Any] = {
    "a": {"kind": "action", "tool": "daimon-actions/lead_intake_scan", "args": {}, "next": "f"},
    "f": {"kind": "finish"},
}
LEAD = (
    "From: Ada <ada@synthetic.example>\nTo: intake@example.test\n"
    "We would like to commission a forecasting project.\nAda, Synthetic synthetic.example"
)


class Ports:
    """Gmail, HubSpot and Discord for the test: a mailbox of two mails; every write lands."""

    def __init__(self) -> None:
        self.writes: list[str] = []
        self.scan_error: Exception | None = None
        self.scans = 0
        self.write_error: Exception | None = None
        #: The sender's company domain: one a research step may look up when not `.example`.
        self.domain = "synthetic.example"
        #: What the mailbox holds: every scan lists it all.
        self.mails = ["m-1", "m-2"]

    async def scan(self, *_args: object) -> tuple[list[str], str | None]:
        self.scans += 1
        if self.scan_error is not None:
            raise self.scan_error
        return list(self.mails), None

    async def source(self, _config: IntakeConfig, source: LeadSource, _actor: object) -> Any:
        who = _sender(source.message_id)
        return VerifiedSource(
            source=source,
            text=LEAD.replace("synthetic.example", self.domain).replace("ada@", f"{who}@"),
            recipients=("intake@example.test",),
            sender_name="Ada",
            sender_address=f"{who}@{self.domain}",
            subject="Forecasting",
        )

    async def recover(self, *_args: object) -> str | None:
        return None

    def replay_safe(self, _effect: EffectRequest) -> bool:
        return False

    async def write(self, _config: IntakeConfig, effect: EffectRequest) -> str:
        if self.write_error is not None:
            raise self.write_error
        self.writes.append(effect.step)
        return str(100 + len(self.writes))


def _writable(channel_id: str) -> NativeChannel:
    return NativeChannel(
        id=channel_id, guild_id="1", parent_id=None, category_id=None, is_text=True,
        is_thread=False, private_thread=False, everyone_can_view=False, can_view=True,
        can_read_history=True, in_thread_or_manages=True, thread_view_refusal=None,
        view_refusal=None, send_refusal=None, create_thread_refusal=None,
    )  # fmt: skip


class Native:
    def __init__(self, *_args: object, **_kw: object) -> None:
        pass

    async def channel(self, channel_id: str) -> NativeChannel:
        if channel_id in ("2", "555"):  # the sales channel and the workflow's home
            return _writable(channel_id)
        thread = _writable(channel_id)
        return NativeChannel(
            **{**thread.__dict__, "is_text": False, "is_thread": True, "parent_id": "2"}
        )


class Members:
    def __init__(self, *_args: object) -> None:
        pass

    async def resolve(self, *_args: object, **_kw: object) -> Membership:
        return Membership(is_member=True)


async def _setup(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, ports: Ports
) -> tuple[World, IntakeStore, UUID, Any]:
    world = await make_world(db_session, FLOW, "a", home="555")
    store, fernet = await _intake(world, monkeypatch, ports)
    run = await world.run()
    await world.claim(run.id, "a")
    return world, store, run.id, fernet


async def _intake(
    world: World, monkeypatch: pytest.MonkeyPatch, ports: Ports | None
) -> tuple[IntakeStore, Any]:
    """Lead intake bound to the world's workflow, its owner's Discord facts all granted."""
    await world.grant_all()  # the admin approves the unattended write at publish
    async with world.sm.begin() as s:
        await identity.create_platform_principal(
            s, tenant_id=world.tenant_id, platform="discord", external_id=OWNER,
            account_id=world.owner,
        )  # fmt: skip
    world.settings.discord = DiscordSettings(bot_token=SecretStr("t"))  # pyright: ignore[reportAttributeAccessIssue]
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(world.sm, fernet, world.tenant_id)
    await store.configure(
        IntakeConfig(
            agent_id=world.workflow_id,
            guild_id="1",
            channel_id="2",
            source_connection_id="gmail-1",
            gmail_mailbox="owner@example.test",
            crm_connection_id="hubspot-1",
            portal_id="3",
            recipients=("intake@example.test",),
            workflow_id=world.workflow_id,
            mode="crm_paused",
            reconciliation_start=datetime.now(UTC) - timedelta(days=1),
        ),
        {"hubspot_access_token": "synthetic"},
    )
    if ports is not None:  # None: the real ports, as far as the vendors' own edge
        monkeypatch.setattr(flow, "HttpIntakePorts", lambda *_a, **_k: ports)
    monkeypatch.setattr(flow, "RestNativeLeadPermissions", Native)
    monkeypatch.setattr(flow, "DiscordRestMembershipResolver", Members)

    async def nothing(*_args: object, **_kw: object) -> None:
        return None

    monkeypatch.setattr(flow, "speaker_refusal", nothing)
    monkeypatch.setattr(flow, "place_refusal", nothing)
    monkeypatch.setattr(flow, "workflow_delivery_gate", nothing)
    return store, fernet


def _work(world: World, run_id: UUID) -> Any:
    return SimpleNamespace(
        run=SimpleNamespace(id=run_id, tenant_id=world.tenant_id, workflow_id=world.workflow_id),
        node=SimpleNamespace(),
        spec=parse_spec({"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": FLOW}),
    )


async def _no_agent(*_args: object) -> AgentRef:
    return AgentRef.none()


async def test_a_scan_names_each_mail_to_decide_by_its_ledger_digest_only(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    ports = Ports()
    world, store, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    found = await handlers["lead_intake_scan"](_work(world, run_id))
    config, _ = await store.configuration()
    digests = [store.source_digest(config, m) for m in ("m-1", "m-2")]
    assert found == {"mails": [{"mail": d} for d in digests], "caught_up": True, "more": False}
    assert "m-1" not in json.dumps(found), "no Gmail id leaves the ledger"

    ports.scan_error, ports.scans = TimeoutError("synthetic Gmail outage"), 0
    with pytest.raises(ToolFailed, match="mailbox could not be read"):
        await handlers["lead_intake_scan"](_work(world, run_id))
    assert ports.scans == 1, "a failed page stops the scan at once"


async def test_apply_delivers_what_was_decided(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    ports = Ports()
    world, store, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    await handlers["lead_intake_scan"](_work(world, run_id))
    async with flow.workflow_intake(
        world.sm, world.settings, fernet, run_id, world.tenant_id, _no_agent
    ) as (
        service,
        _,
    ):
        assert isinstance(service, IntakeService)
        decided = await service.decide(
            LeadDraft(
                message_id="m-1",
                classification="project",
                opportunity_description="Forecasting project",
                thread_content="Research, then a draft reply.",
                enquirer_email="ada@synthetic.example",
                company_name="Synthetic",
                company_domain="synthetic.example",
                enquirer_evidence="From: Ada <ada@synthetic.example>",
                company_evidence="Ada, Synthetic synthetic.example",
            ),
            OWNER,
        )
    assert ports.writes == [], "a decision has no effect yet"
    applied = await handlers["lead_intake_apply"](_work(world, run_id))
    assert applied == {"attempted": 1, "more": False}
    assert "starter" in ports.writes and (await store.get(decided.id)).progress.discord_thread_id


@pytest.mark.parametrize("change", ["untrusted", "not_running", "another_workflow"])
async def test_only_a_live_trusted_run_of_the_bound_workflow_acts_for_lead_intake(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    ports = Ports()
    world, store, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    if change == "another_workflow":
        config, credentials = await store.configuration()
        other = await world.add_workflow(FLOW, "a")
        await store.configure(
            config.model_copy(update={"workflow_id": other, "revision": config.revision + 1}),
            credentials,
        )
    else:
        values = {"untrusted_inputs": True} if change == "untrusted" else {"status": "succeeded"}
        async with world.sm.begin() as s:
            await s.execute(update(WorkflowRun).where(WorkflowRun.id == run_id).values(**values))
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    with pytest.raises(ToolFailed) as refused:
        await handlers["lead_intake_scan"](_work(world, run_id))
    assert refused.value.sent is False, "refused before anything happened"
    assert ports.writes == []


@pytest.mark.parametrize("refusal", ["protected_channel", "audience_unreadable"])
async def test_the_workflows_own_posting_rule_holds_a_delivery_back(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    ports = Ports()
    world, _, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    await handlers["lead_intake_scan"](_work(world, run_id))
    async with flow.workflow_intake(
        world.sm, world.settings, fernet, run_id, world.tenant_id, _no_agent
    ) as (
        service,
        _,
    ):
        await service.decide(
            LeadDraft(
                message_id="m-1",
                classification="project",
                opportunity_description="Forecasting project",
                thread_content="Research, then a draft reply.",
                enquirer_email="ada@synthetic.example",
                company_name="Synthetic",
                company_domain="synthetic.example",
                enquirer_evidence="From: Ada <ada@synthetic.example>",
                company_evidence="Ada, Synthetic synthetic.example",
            ),
            OWNER,
        )

    async def refuse(*_args: object, **_kw: object) -> str:
        return refusal

    monkeypatch.setattr(flow, "place_refusal", refuse)
    if refusal == "protected_channel":
        applied = await handlers["lead_intake_apply"](_work(world, run_id))
        assert applied == {"attempted": 0, "more": False}, (
            "a refused channel waits, posting nothing"
        )
    else:
        with pytest.raises(RuntimeError, match="audience_unreadable"):
            await handlers["lead_intake_apply"](_work(world, run_id))  # failed for now: retried
    assert ports.writes == []


async def test_apply_fails_its_step_when_a_provider_did_not_answer(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delivery that failed for now fails the step, so the run's end says so."""
    ports = Ports()
    world, _, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    await handlers["lead_intake_scan"](_work(world, run_id))
    async with flow.workflow_intake(
        world.sm, world.settings, fernet, run_id, world.tenant_id, _no_agent
    ) as (service, _):
        await service.decide(_lead_draft(), OWNER)
    real = IntakeService._resume  # pyright: ignore[reportPrivateUsage]

    async def unanswered(self: IntakeService, intake_id: UUID) -> Any:
        # As `_resume` leaves a record whose provider did not answer.
        record = await real(self, intake_id)
        return record.model_copy(update={"status": "pending", "error_code": "provider_unavailable"})

    monkeypatch.setattr(IntakeService, "_resume", unanswered)
    with pytest.raises(ToolFailed, match="could not be delivered yet") as failed:
        await handlers["lead_intake_apply"](_work(world, run_id))
    assert failed.value.transient, "the step is retried; the mail waits"


class _InProcess:
    """Daimon's own actions, run in this process as the scheduler's client runs them."""

    def __init__(self, handlers: dict[str, Any]) -> None:
        self.handlers = handlers

    async def server_url(self, work: runs.StepWork, server: str, /) -> str | None:
        return "daimon-actions:"

    async def call(self, work: runs.StepWork, url: str, tool: str, *_a: Any, **_k: Any) -> Any:
        return await self.handlers[tool](work)


async def test_a_run_that_leaves_work_undone_ends_failed_and_tells_its_owners_once(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The published template, as it runs: delivery goes on, then a run that left mail
    undecided or a lead unresearched ends failed, told on the first failure of a streak.
    A retried run passes once later runs did that work, unless it can no longer be done."""
    import yaml

    text = (Path(__file__).resolve().parents[3] / "defaults/workflows/lead_intake.yaml").read_text()
    spec = yaml.safe_load(text.replace("<AGENT>", "sales").replace("<DECIDE>", "Decide it."))
    world = await make_world(
        db_session,
        spec["nodes"],
        spec["start"],
        home="555",
        spec_fields={"defaults": spec["defaults"]},
    )
    ports = Ports()
    ports.domain = "synthetic.co.uk"  # a lead a research step may look up
    store, fernet = await _intake(world, monkeypatch, ports)
    config, _ = await store.configuration()
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    action = ActionStepExecutor(world.sm, world.settings, _InProcess(handlers), clock=lambda: NOW)
    fails: set[str] = set()

    async def agent(work: runs.StepWork) -> engine.Outcome:
        """A decide step decides its mail, and a research step stores its lines, unless
        told to fail. m-1 and m-3 are leads; m-2 is not."""
        item = cast(dict[str, Any], work.step.inputs)["item"]
        async with flow.workflow_intake(
            world.sm, world.settings, fernet, work.run.id, world.tenant_id, _no_agent
        ) as (service, _):
            if "lead" in item:
                if "research" in fails:
                    if "hold" in fails:
                        fails.add("held")  # from now on in this run, its post waits
                    return engine.Failed("agent", "Research failed.")
                lead = UUID(item["lead"])
                assert await service.research_subject(lead) == ports.domain
                assert await service.set_research(lead, ["Makes forecasting tools."])
                return engine.Succeeded(summary="Researched.")
            mail = await store.discovered_message(config, item["mail"])
            if mail is None or mail in fails:
                return engine.Failed("agent", "The agent stopped without deciding this mail.")
            other = LeadDraft(classification="other", reason="Spam")
            lead = _lead_draft(ports.domain, _sender(mail))
            draft = lead if mail in ("m-1", "m-3") else other
            await service.decide(draft.model_copy(update={"message_id": mail}), OWNER)
        return engine.Succeeded(summary="Decided.")

    async def drive(run_id: UUID) -> tuple[str, str | None]:
        """Every ready step, as the scheduler runs it; how the run ended and why."""
        while ready := [
            key
            for key, step in ((await world.steps(run_id)) | (await world.items(run_id))).items()
            if step.status == "ready"
        ]:
            claimed = await world.claim(run_id, ready[0])
            executors = {"action": action, "agent": agent}
            await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
        ended = await world.get(run_id)
        return ended.status, ended.failure_message

    async def run(*failing: str) -> tuple[str, str | None]:
        fails.clear()
        fails.update(failing)
        started.append((await world.run()).id)
        return await drive(started[-1])

    async def retry(run_id: UUID) -> tuple[str, str | None]:
        fails.clear()
        retried = await runs.redrive(
            world.sm, world.settings, run_id=run_id, account_id=world.owner, now=NOW
        )
        assert not isinstance(retried, Refusal), retried
        return await drive(run_id)

    started: list[UUID] = []

    async def notices() -> list[object]:
        async with world.sm() as s:
            kinds = await s.scalars(select(WorkflowDelivery.kind))
        return [kind for kind in kinds if kind == "notice"]

    async def place(*_args: object, **_kw: object) -> str | None:
        """The sales channel holds posts back once told to: a held post waits."""
        return "protected_channel" if "held" in fails else None

    monkeypatch.setattr(flow, "place_refusal", place)

    again = "If this keeps happening, ask an admin."
    gone_out = "1 lead goes out without research on its company, and it is not tried again."
    # Neither mail decided: the run ends failed and its owners are told.
    assert await run("m-1", "m-2") == (
        "failed",
        f"2 mails could not be decided. The next run tries them again. {again}",
    )
    assert len(await notices()) == 1
    # One decided and delivered without the research that failed for it, the other not:
    # failed again, and the same streak is not told twice.
    assert await run("m-2", "research") == (
        "failed",
        f"1 mail could not be decided. The next run tries it again. {gone_out} {again}",
    )
    assert "starter" in ports.writes, "the decided lead is delivered all the same"
    assert len(await notices()) == 1
    # Lead intake's own notices add none for the two failed runs: the card told them. Its
    # late-mail notice still holds the mail that waits.
    async with world.sm.begin() as s:
        await s.execute(
            update(LeadMailboxMessageRecord)
            .where(LeadMailboxMessageRecord.tenant_id == world.tenant_id)
            .values(discovered_at=datetime.now(UTC) - timedelta(hours=4))
        )
    due = {n.key for n in await due_lead_notices(world.sm, fernet, now=datetime.now(UTC))}
    assert "undecided:open" in due and "failing:open" not in due, due
    # The last mail decided, then no new mail: each run succeeds, and nobody is told.
    assert await run() == ("succeeded", None)
    assert await run() == ("succeeded", None)
    assert len(await notices()) == 1
    # A new lead whose research failed while its post waits: research is still due, so the
    # next run does it. A new streak is told.
    ports.mails.append("m-3")
    assert await run("research", "hold") == (
        "failed",
        f"Research on 1 lead's company could not be done. The next run tries it again. {again}",
    )
    assert len(await notices()) == 2
    assert await run() == ("succeeded", None)
    # Retried, a run passes once later runs decided its mail and researched its lead: what
    # holds now is judged, not its steps. A lead that went out without research stays so.
    assert await retry(started[0]) == ("succeeded", None)
    assert await retry(started[4]) == ("succeeded", None)
    assert await retry(started[1]) == ("failed", f"{gone_out} {again}")


def test_what_a_run_left_undone_reads_as_a_count() -> None:
    assert flow.undone_words(0, 0) is None, "nothing left undone fails nothing"
    assert flow.undone_words(0, 2, 3) == (
        "Research on 2 leads' companies could not be done. The next run tries them again."
        " 3 leads go out without research on their company, and it is not tried again."
    )


async def test_apply_pages_past_records_that_wait(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each page starts after the last, so records that stay pending never starve the rest."""
    ports = Ports()
    world, _, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    await handlers["lead_intake_scan"](_work(world, run_id))
    async with flow.workflow_intake(
        world.sm, world.settings, fernet, run_id, world.tenant_id, _no_agent
    ) as (service, _):
        first = await service.decide(_lead_draft(), OWNER)
        second = await service.decide(_lead_draft().model_copy(update={"message_id": "m-2"}), OWNER)
    pages: list[tuple[object, list[object]]] = []
    real = IntakeService.resume_batch

    async def one_at_a_time(self: IntakeService, reads: Any, **kw: Any) -> Any:
        batch = await real(self, reads, **{**kw, "limit": 1})
        pages.append((kw.get("after_id"), [r.id for r in batch.results]))
        return batch

    monkeypatch.setattr(IntakeService, "resume_batch", one_at_a_time)
    await handlers["lead_intake_apply"](_work(world, run_id))
    assert pages[0][0] is None and pages[1][0] == pages[0][1][0], "the second page starts after"
    assert {r for _, ids in pages for r in ids} == {first.id, second.id}, "both are reached"


async def test_a_workflow_homed_in_a_sealed_room_acts_for_nobody(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    ports = Ports()
    world, _, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    monkeypatch.setattr(flow, "home_of", lambda *_a: "555")
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    with pytest.raises(ToolFailed, match="sealed room") as refused:
        await handlers["lead_intake_scan"](_work(world, run_id))
    assert refused.value.sent is False and ports.scans == 0


def _sender(mail: str) -> str:
    """m-3 comes from another person: one sender's later lead mail joins their lead."""
    return "bo" if mail == "m-3" else "ada"


def _lead_draft(domain: str = "synthetic.example", who: str = "ada") -> LeadDraft:
    return LeadDraft(
        message_id="m-1",
        classification="project",
        opportunity_description="Forecasting project",
        thread_content="Research, then a draft reply.",
        enquirer_email=f"{who}@{domain}",
        company_name="Synthetic",
        company_domain=domain,
        enquirer_evidence=f"From: Ada <{who}@{domain}>",
        company_evidence=f"Ada, Synthetic {domain}",
    )


def test_the_apply_step_posts_only_where_the_operator_configured() -> None:
    """A deliberate difference from a Post step: lead intake posts only in the sales channel
    and the routes an operator configured, so a workflow's reach limits, which bound the
    places and people an author's Post may name, do not apply; its speaker and place rules
    do (`speaker_refusal`, `place_refusal`)."""
    import inspect

    source = inspect.getsource(flow.workflow_intake)
    assert "speaker_refusal" in source and "place_refusal" in source
    assert "check_reach" not in source and "within" not in source


async def test_apply_goes_on_from_where_the_last_run_stopped(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    ports = Ports()
    world, _, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    await handlers["lead_intake_scan"](_work(world, run_id))
    async with flow.workflow_intake(
        world.sm, world.settings, fernet, run_id, world.tenant_id, _no_agent
    ) as (service, _):
        first = await service.decide(_lead_draft(), OWNER)
        await service.decide(_lead_draft().model_copy(update={"message_id": "m-2"}), OWNER)
    starts: list[object] = []
    real = IntakeService.resume_batch

    async def one_page(self: IntakeService, reads: Any, **kw: Any) -> Any:
        starts.append(kw.get("after_id"))
        batch = await real(self, reads, **{**kw, "limit": 1})
        # This run stops after one page, as a deadline would stop it.
        return type(batch)(
            batch.results, has_more_pending=True, has_more_archives=False,
            last_id=batch.last_id, failed=0,
        )  # fmt: skip

    monkeypatch.setattr(flow, "STEP_PAGES", 1)
    monkeypatch.setattr(IntakeService, "resume_batch", one_page)
    await handlers["lead_intake_apply"](_work(world, run_id))
    await handlers["lead_intake_apply"](_work(world, run_id))
    assert starts == [None, first.id], "the next run starts after the record the last one did"


async def test_apply_in_capture_mode_delivers_nothing_and_fails_nothing(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    ports = Ports()
    world, store, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"mode": "capture"}), credentials)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    applied = await handlers["lead_intake_apply"](_work(world, run_id))
    assert applied == {"attempted": 0, "more": False} and ports.writes == []
    # Nothing is delivered, so nothing is researched either.
    assert await handlers["lead_intake_research_due"](_work(world, run_id)) == {"leads": []}


async def test_a_scan_save_never_undoes_the_apply_cursor(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cursor is lead intake's own state: a scan that read the state before the apply
    step moved it keeps it, and only the apply step moves it."""
    _, store, _, _ = await _setup(db_session, monkeypatch, Ports())
    config, _ = await store.configuration()
    read_before = await store.mailbox(config)
    marker = uuid4()
    await store.save_apply_cursor(config, marker)
    await store.save_mailbox(config, read_before)
    assert await store.apply_cursor(config) == marker
    await store.save_apply_cursor(config, None)
    assert await store.apply_cursor(config) is None


async def test_apply_wraps_its_leads_while_archives_still_wait(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A backlog of archive retries never holds the lead cursor past the waiting leads."""
    ports = Ports()
    world, store, run_id, fernet = await _setup(db_session, monkeypatch, ports)
    config, _ = await store.configuration()
    await store.save_apply_cursor(config, uuid4())
    real = IntakeService.resume_batch

    async def archives_left(self: IntakeService, reads: Any, **kw: Any) -> Any:
        batch = await real(self, reads, **kw)
        return type(batch)(
            batch.results, has_more_pending=False, has_more_archives=True,
            last_id=batch.last_id, failed=0,
        )  # fmt: skip

    monkeypatch.setattr(flow, "STEP_PAGES", 1)
    monkeypatch.setattr(IntakeService, "resume_batch", archives_left)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    assert (await handlers["lead_intake_apply"](_work(world, run_id)))["more"] is True
    assert await store.apply_cursor(config) is None, "the leads start over next run"


_MAIL_ID = "18c2f0a1b2c3d4e5"
_NEWSLETTER = "From: News <news@synthetic.example>\nTo: intake@example.test\n\nThis week's news."


async def test_the_published_workflow_reaches_gmail_only_through_lead_intakes_own_requests(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The published template as the scheduler runs it, with the real ports as far as Gmail's
    own edge: the mailbox is listed for the scan's exact window, the one mail is read whole to
    decide it, and a mail that is not a lead is marked read and archived, nothing else."""
    import yaml

    text = (Path(__file__).resolve().parents[3] / "defaults/workflows/lead_intake.yaml").read_text()
    spec = yaml.safe_load(text.replace("<AGENT>", "sales").replace("<DECIDE>", "Decide it."))
    world = await make_world(
        db_session, spec["nodes"], spec["start"], home="555",
        spec_fields={"defaults": spec["defaults"]},
    )  # fmt: skip
    store, fernet = await _intake(world, monkeypatch, None)
    config, _ = await store.configuration()
    await store.configure(config, {"hubspot_access_token": "h", "gmail_access_token": "g"})
    sent: list[tuple[str, str, dict[str, str], object]] = []

    async def gmail(_transport: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        """Gmail's own edge: every request any client of the process sends out."""
        await request.aread()
        assert request.url.host == "gmail.googleapis.com", f"only Gmail is asked: {request.url}"
        path = request.url.path.removeprefix("/gmail/v1/users/me/")
        body = json.loads(request.content) if request.content else None
        sent.append((request.method, path, dict(request.url.params), body))
        # Gmail API v1 reference fields, values made up (shape not observed).
        answers: dict[str, dict[str, object]] = {
            "profile": {"emailAddress": "owner@example.test", "historyId": "1"},
            "messages": {"messages": [{"id": _MAIL_ID, "threadId": _MAIL_ID}]},
            f"messages/{_MAIL_ID}": {
                "id": _MAIL_ID,
                "threadId": _MAIL_ID,
                "labelIds": ["INBOX", "UNREAD"],
                "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
                "raw": base64.urlsafe_b64encode(_NEWSLETTER.encode()).decode(),
            },
            f"messages/{_MAIL_ID}/modify": {"id": _MAIL_ID, "labelIds": []},
        }
        return httpx.Response(200, json=answers[path], request=request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", gmail)
    handlers = flow.lead_intake_handlers(world.sm, world.settings, fernet, _no_agent)
    action = ActionStepExecutor(world.sm, world.settings, _InProcess(handlers), clock=lambda: NOW)

    async def agent(work: runs.StepWork) -> engine.Outcome:
        """The decide step's agent: the one mail is a newsletter."""
        item = cast(dict[str, Any], work.step.inputs)["item"]
        mail = await store.discovered_message(config, item["mail"])
        async with flow.workflow_intake(
            world.sm, world.settings, fernet, work.run.id, world.tenant_id, _no_agent
        ) as (service, _):
            await service.decide(
                LeadDraft(message_id=mail, classification="other", reason="a newsletter"), OWNER
            )
        return engine.Succeeded(summary="Decided.")

    run_id = (await world.run()).id
    while ready := [
        key
        for key, step in ((await world.steps(run_id)) | (await world.items(run_id))).items()
        if step.status == "ready"
    ]:
        claimed = await world.claim(run_id, ready[0])
        executors = {"action": action, "agent": agent}
        await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    assert (await world.get(run_id)).status == "succeeded"
    async with world.sm() as session:
        [(start, end)] = (
            await session.execute(
                select(LeadMailboxScanRecord.window_start, LeadMailboxScanRecord.window_end)
            )
        ).all()
    window = f"in:anywhere after:{int(start.timestamp()) - 1} before:{int(end.timestamp())}"
    assert sent == [
        ("GET", "profile", {}, None),
        (
            "GET",
            "messages",
            {"q": window, "includeSpamTrash": "true", "maxResults": "100"},
            None,
        ),
        ("GET", "profile", {}, None),
        ("GET", f"messages/{_MAIL_ID}", {"format": "raw"}, None),
        ("GET", "profile", {}, None),
        ("GET", f"messages/{_MAIL_ID}", {"format": "minimal"}, None),
        ("GET", "profile", {}, None),
        ("POST", f"messages/{_MAIL_ID}/modify", {}, {"removeLabelIds": ["INBOX", "UNREAD"]}),
    ]
