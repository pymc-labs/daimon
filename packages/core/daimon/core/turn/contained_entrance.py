"""What a turn's preparation asks first: does its admission carry a contained run, and whole?

Every turn asks it, so nothing here loads a provider's package."""

from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING

import structlog
from daimon.core.contained_run import ContainedRun, RunIdentity
from daimon.core.turn.errors import AdmissionDenied

if TYPE_CHECKING:
    from uuid import UUID

    from daimon.core.turn.admission import Admission

log = structlog.get_logger(__name__)


def contained_pair(
    admission: Admission, tenant_id: UUID, served: Collection[str]
) -> tuple[ContainedRun, RunIdentity] | None:
    """The policy and the run an admission carries together, or None for an ordinary turn.

    `served` is the kinds the turn's provider has a check for. Anything else is refused: half
    a pair, two that differ, a shared thread, a kind or a provider without a check."""
    contained, run = admission.contained, admission.contained_identity
    if contained is None and run is None:
        return None
    if (
        contained is None
        or run is None
        # A shared thread's session is its owner's, and carries no credential of the run.
        or admission.shared_owner is not None
        # The policy, the run and the admission name one agent.
        or contained.agent_id != run.agent_id
        or (run.kind, run.tenant_id, run.account_id, run.agent_id)
        != (contained.kind, tenant_id, admission.account_id, admission.agent.id)
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    if run.kind not in served:
        log.warning("contained.kind_not_served", kind=run.kind, run_id=str(run.id))
        raise AdmissionDenied(reason="backend_unsupported")
    return contained, run


def admitted_pair(admission: Admission, tenant_id: UUID) -> tuple[ContainedRun, RunIdentity] | None:
    """`contained_pair` for the provider that the admission names.

    Asked wherever the preparation of a turn can begin, before a provider is asked or made
    anything: by `bind_session_impl`, and by `counterpart_pin`, which admission runs first."""
    from daimon.core.turn.runtimes import hosted_backend

    revision = admission.backend_revision
    host = hosted_backend(revision.profile) if revision is not None else None
    served = host.contained_kinds if host is not None else frozenset[str]()
    return contained_pair(admission, tenant_id, served)
