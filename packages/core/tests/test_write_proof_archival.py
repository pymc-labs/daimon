"""Removing an agent blocks claims and retires unused approvals during recovery."""

from __future__ import annotations

from dataclasses import replace

import pytest
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.mux_state import fixed_clock
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

from .write_proof_support import Case, at
from .write_proof_support import case as case


@pytest.mark.parametrize("delete", [False, True], ids=["archive", "delete"])
async def test_removed_owned_agent_blocks_claims_and_retires_unused_approvals(
    case: Case, delete: bool
) -> None:
    store = SelfHostedAgents(case.factory)
    scope = owned_scope(case.tenant, None)
    agent = await store.find_by_derived_uuid(scope, case.subject.agent_id)
    assert agent is not None, "the approval fixture needs a live owned agent"
    previous_tool = replace(case, subject=replace(case.subject, tool="other"))
    await previous_tool.answered()
    claimed = await previous_tool.claimed()
    pending = await case.issue_row("pending", created=4)
    approved = await case.answered("approved", created=5)
    remove_agent = store.delete if delete else store.archive
    await remove_agent(scope, agent.ref, key="remove")
    result = await case.commit(case.claim(), seconds=8)
    assert result == proofs.Result(proofs.Outcome.REFUSED), "removal must block a later claim"
    assert (await case.rows())[approved.id] == approved, "the refused claim must leave the approval"
    assert await proofs.sweep(case.factory, clock=fixed_clock(at(9))) == 0, "recovery must finish"
    rows = await case.rows()
    assert rows[claimed.id] == claimed, "recovery must preserve the earlier claim"
    for unused_approval in (pending, approved):
        retired = unused_approval.model_copy(update={"status": "retired", "finished_at": at(9)})
        assert rows[unused_approval.id] == retired, "recovery must retire the unused approval"


async def test_managed_replacement_cannot_inherit_approval(case: Case) -> None:
    removed_agent_id = derive_agent_uuid(tenant_id=case.tenant, ma_agent_id="agent_old")
    case = replace(case, subject=replace(case.subject, agent_id=removed_agent_id))
    approval = await case.answered()
    router = MARouter()
    router.add_agent_list(ma_agent(id="agent_new", tenant_id=case.tenant))
    async with build_fake_anthropic(router.dispatch) as client:
        result = await case.commit(replace(case.claim(), client=client), seconds=3)
        assert result.outcome == proofs.Outcome.REFUSED, "the original agent is absent"
        assert await proofs.sweep(case.factory, clock=fixed_clock(at(4)), client=client) == 0, (
            "recovery must finish"
        )
    assert (await case.rows())[approval.id].status == "retired", "recovery must retire the approval"
