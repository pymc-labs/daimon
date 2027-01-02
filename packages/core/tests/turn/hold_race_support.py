"""One hosted turn whose requester becomes an outside guest while it is prepared."""

from __future__ import annotations

from dataclasses import replace
from types import ModuleType

import pytest
from daimon.core.authz import Place, Surface, build_agent_ref, build_subject
from daimon.core.mcp_hold import hold_key
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.turn.admission import AdmissionGrant
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.prepare import PreparedTurn, ProviderPreparationRequest, bind_session_impl
from mux.contracts.ids import ThreadRef
from mux.state.lease import Slot


async def refuses_a_hold_that_changes_once_the_runtime_is_built(
    request: ProviderPreparationRequest, host: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> PreparedTurn:
    """The requester is marked foreign after the runtime took its admission and before `host`
    decides again. That turn is refused with no conversation bound; the same message, prepared
    again with the very same admission, runs on one hold. Returns that second turn."""
    factory = request.deps.turn_runtime_factory
    assert factory is not None and request.deps.state_store is not None
    revision, channel = request.admission.backend_revision, "C-SYN-1"
    assert revision is not None
    made_with: list[str | None] = []  # the hold each runtime, and so its credential, is given

    def building(built: ProviderPreparationRequest):
        made_with.append(hold_key(built.admission.hold))
        return factory(built)

    real = host.reauthorize
    marked = False

    async def marks_foreign_first(deps, admission):
        nonlocal marked
        if not marked:
            marked = True
            async with request.deps.sessionmaker.begin() as db:
                principal = await get_or_create_platform_principal(
                    db,
                    tenant_id=request.tenant_id,
                    platform=request.platform,
                    external_id=request.external_user_id,
                )
                await mark_principal_foreign(db, principal_id=principal.id, home_id="elsewhere")
        return await real(deps, admission)

    monkeypatch.setattr(host, "reauthorize", marks_foreign_first)
    admission = request.admission
    if admission.grant is None:
        place = Place(channel_id=request.thread_id, parent_channel_id=channel)
        grant = AdmissionGrant(
            tenant_id=request.tenant_id,
            subject=build_subject(is_admin=False, platform_user_id=request.external_user_id),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=build_agent_ref(admission.agent.name, admission.agent.metadata, "test"),
            run_place=place,
            channel_id=channel,
            thread_id=request.thread_id,
            is_dm=False,
            human_invocation=True,
            platform=request.platform,
        )
        admission = replace(admission, grant=grant)
    assert admission.grant is not None and admission.hold is None
    deps = replace(request.deps, turn_runtime_factory=building)
    slot = Slot(
        thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id),
        account_id=request.scope.account_id,
    )

    async def bind() -> PreparedTurn:
        return await bind_session_impl(
            deps,
            admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=request.thread_id,
            session_account_id=request.session_account_id,
            reuse_existing=True,
            now=request.now,
        )

    async def recorded() -> str | None:
        binding = await request.deps.state_store.get_binding(slot)
        return None if binding is None else binding.native_refs["credential_hold"]

    refused = None
    try:
        await bind()
    except SessionBusyError as busy:
        refused = busy.pending_reasons
    assert marked and made_with == [None]
    assert await recorded() in (None, "none"), "the record names a hold the credential lacks"
    assert refused == ("seal",)
    assert await recorded() is None, "a refused first turn leaves no conversation"

    again = await bind()
    guest = f"{request.platform}:{admission.grant.channel_id}:client"
    assert made_with == [None, guest]
    assert await recorded() == guest == hold_key(again.admission.hold)
    return again
