"""Removing an agent leaves execution authority and approval deadlines in force."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Literal
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
import pytest
from daimon.core.agent_lifecycle import archive_agent_and_cleanup
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import ProofReceipt, WriteProofRow
from daimon.core.stores.mux_state import fixed_clock
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import (
    build_fake_anthropic,
    list_response,
    make_archive_agent_handler,
)

from .write_proof_support import LIVE, Case, at, only, settlement
from .write_proof_support import case as case


@pytest.fixture
async def removed_agent(
    case: Case, request: pytest.FixtureRequest
) -> AsyncIterator[tuple[Case, WriteProofRow, WriteProofRow, WriteProofRow]]:
    scope = owned_scope(case.tenant, None)
    store = SelfHostedAgents(case.factory)
    removal: str = request.param
    owned_agent = None
    if removal != "managed-archive":
        spec = AgentSpec(name="example", model=ModelRef(provider=LOOP.provider, id="example-model"))
        owned_agent = await store.create(scope, spec, key="seed")
    native_id = "agent_example" if owned_agent is None else owned_agent.ref.id
    agent_id = derive_agent_uuid(tenant_id=case.tenant, ma_agent_id=native_id)
    case = replace(case, subject=replace(case.subject, agent_id=agent_id))
    previous_tool = replace(case, subject=replace(case.subject, tool="other"))
    await previous_tool.answered()
    claimed = await previous_tool.claimed()
    pending = await case.issue_row("pending", created=4, seconds=21)
    approved = await case.answered("approved", created=5)

    if owned_agent is None:
        agent = ma_agent(id=native_id, name="example", tenant_id=case.tenant)
        handler = make_archive_agent_handler(name=agent.name)

        def archive_request(request: httpx.Request) -> httpx.Response:
            if (request.method, request.url.path) == ("GET", "/v1/agents"):
                return list_response([agent.model_dump(mode="json")])
            assert (request.method, request.url.path) == (
                "POST",
                "/v1/agents/agent_example/archive",
            )
            return handler(request)

        async with build_fake_anthropic(archive_request) as client:
            await archive_agent_and_cleanup(
                client,
                case.factory,
                tenant_id=case.tenant,
                name=agent.name,
                agent=agent,
                scope=scope,
            )
    else:
        remove = store.delete if removal == "owned-delete" else store.archive
        await remove(scope, owned_agent.ref, key="remove")

    send = AsyncMock(side_effect=AssertionError("approval recovery or claim called a provider"))
    with patch.object(httpx.AsyncClient, "send", send):
        yield case, pending, approved, claimed
    send.assert_not_awaited()


@pytest.mark.parametrize(
    "removed_agent", ["owned-archive", "owned-delete", "managed-archive"], indirect=True
)
async def test_removed_agent_approval_can_be_claimed_once_for_exact_content(
    removed_agent: tuple[Case, WriteProofRow, WriteProofRow, WriteProofRow],
) -> None:
    case, pending, approved, previous_claim = removed_agent
    original = {row.id: row for row in (pending, approved, previous_claim)}
    assert await proofs.sweep(case.factory, clock=fixed_clock(at(8))) == 0
    assert await case.rows() == original

    replacement = replace(case, subject=replace(case.subject, agent_id=uuid4()))
    other_run = case.another_run()
    assert await replacement.commit(replacement.claim(), seconds=9) == proofs.Result(
        proofs.Outcome.UNCHANGED
    )
    assert await other_run.commit(other_run.claim(), seconds=9) == proofs.Result(
        proofs.Outcome.UNCHANGED
    )
    assert await case.commit(
        case.claim({"person": {"name": "item-b", "n": 1}}), seconds=9
    ) == proofs.Result(proofs.Outcome.UNCHANGED)
    assert await case.rows() == original

    claimed = await case.claimed(seconds=10)
    assert claimed == approved.model_copy(update={"status": "claimed", "claimed_at": at(10)})
    assert await case.commit(case.claim(), seconds=11) == proofs.Result(proofs.Outcome.WAIT)
    settled = await case.commit(settlement(claimed, proofs.Success("saved")), seconds=12)
    assert settled == proofs.Result(
        proofs.Outcome.SETTLED,
        claimed.model_copy(
            update={"status": "done", "finished_at": at(12), "receipt": ProofReceipt(text="saved")}
        ),
    )
    assert await case.commit(case.claim(), seconds=13) == proofs.Result(proofs.Outcome.ALREADY_DONE)
    assert (await case.rows())[previous_claim.id] == previous_claim


@pytest.mark.parametrize("removed_agent", ["managed-archive"], indirect=True)
@pytest.mark.parametrize(
    ("condition", "outcome", "status"),
    [
        ("invalidated", proofs.Outcome.REFUSED, "retired"),
        ("unknown", proofs.Outcome.PROOF_UNVERIFIED, None),
        ("stop", proofs.Outcome.UNCHANGED, "retired"),
        ("expiry", proofs.Outcome.UNCHANGED, "expired"),
    ],
)
async def test_removed_agent_approval_still_requires_authority_before_expiry(
    removed_agent: tuple[Case, WriteProofRow, WriteProofRow, WriteProofRow],
    condition: Literal["invalidated", "unknown", "stop", "expiry"],
    outcome: proofs.Outcome,
    status: str | None,
) -> None:
    case, pending, approved, claimed = removed_agent
    assert await proofs.sweep(case.factory, clock=fixed_clock(at(8))) == 0
    assert await case.rows() == {row.id: row for row in (pending, approved, claimed)}

    seconds = 25 if condition == "expiry" else 9
    claim = case.claim()
    if condition == "stop":
        assert await case.commit(
            proofs.Stop(case.subject.evidence.execution), seconds=seconds
        ) == proofs.Result(proofs.Outcome.RETIRED)
    elif condition == "invalidated":
        invalidated = proofs.Unavailable.INVALIDATED
        claim = replace(
            claim, compare=only(invalidated, dict.fromkeys((pending.id, approved.id), invalidated))
        )
    elif condition == "unknown":
        claim = replace(claim, compare=only(LIVE, {}))
    assert await case.commit(claim, seconds=seconds) == proofs.Result(outcome)
    rows = await case.rows()
    assert rows[claimed.id] == claimed
    for original in (pending, approved):
        expected = (
            original
            if status is None
            else original.model_copy(update={"status": status, "finished_at": at(seconds)})
        )
        assert rows[original.id] == expected
