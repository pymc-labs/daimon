"""What an admin can decide about a GitHub access request now.

Approve and Connect ask `admin_choices` under their locks. Decline asks its first step,
`request_refusal`. The existing review screens do not yet read this answer.

A request that the release before finished but left open is over for this read, for Approve,
Connect and Decline, and for a GitHub confirmation. `left_open_by_release_before` names places
that do not ask.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal

from daimon.core._models import Account, GitHubAccessRequest, TenantGitHubRepo
from daimon.core.agent_pins import POLICY_UNREADABLE_REFUSAL
from daimon.core.stores import github_access
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.github_access import AuthorizedRepo
from daimon.core.stores.github_access_requests import (
    PERSON_WAIT_ERROR,
    AccessRequest,
    is_person_wait,
    left_open_by_release_before,
)
from daimon.core.stores.github_app_installations import get as get_app_installation
from daimon.core.stores.github_connect import require_app_eligible_agent
from daimon.core.stores.github_installation_coverage import installation_covers_repo
from daimon.core.stores.github_panel_grants import (
    RepoChoice,
    load_grants_panel,
    planned_changes,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

Decision = Literal["approve", "connect", "decline"]

DECISION_LABELS: Final[Mapping[Decision, str]] = {
    "approve": "Approve",
    "connect": "Connect and add",
    "decline": "Decline",
}
#: What the agent's provider said of the request's agent: it is there, it was deleted, or nobody
#: knows, because the provider did not answer or was not asked. Only "gone" refuses anything: a
#: repo can be given without the provider.
AgentState = Literal["there", "gone", "unknown"]
UNAVAILABLE_TEXT: Final = "This request is unavailable."
WAITING_TEXT: Final = "Waiting for GitHub confirmation."
CONNECT_FIRST_TEXT: Final = "Connect the repo first."
OWN_CONNECTION_TEXT: Final = (
    "This agent needs its own GitHub connection. In its Details, open GitHub repos, "
    "press Connect GitHub and add the repo. Then open this request again and press Approve. "
    "If it is your own request, ask the agent to continue."
)
AGENT_GONE_TEXT: Final = "This agent is unavailable."
UNKNOWN_ADMIN_TEXT: Final = (
    "Daimon doesn't know you as an admin yet. Send it a message, then try again."
)


class RequestOver(ValueError):
    """The request no longer waits for this decision."""

    def __init__(self) -> None:
        super().__init__(UNAVAILABLE_TEXT)


class NotAnAdmin(ValueError):
    """Daimon does not have the deciding account down as an admin."""


class ConnectFirst(ValueError):
    """A repo of the request can't be added before someone connects it."""

    def __init__(self) -> None:
        super().__init__(CONNECT_FIRST_TEXT)


@dataclass(frozen=True)
class AdminChoices:
    """What one admin reads about a request, and each decision offered or refused."""

    request: AccessRequest
    #: The repos an admin can add to the agent now. Not every name here may be shown: see `names`.
    addable: tuple[RepoChoice, ...] = ()
    #: The names a shared review may show: those the server's own connection reaches.
    names: tuple[str, ...] = ()
    #: How many repos can be added, but are connected for this agent only. Counted, never named.
    own_only: int = 0
    #: How many repos the agent can only read.
    read_only: int = 0
    #: How many repos need a connection. Counted, never named.
    unconnected: int = 0
    #: Why a decision would be refused now. One that is absent can go through.
    refused: Mapping[Decision, ValueError] = field(default_factory=dict[Decision, ValueError])
    #: What the admin reads below the repos.
    note: str | None = None

    @property
    def offered(self) -> tuple[Decision, ...]:
        """The decisions to offer, in order. Connecting is offered only where it is needed."""
        add: Decision = "connect" if self.read_only or self.unconnected else "approve"
        order: tuple[Decision, ...] = (add, "decline")
        return tuple(decision for decision in order if decision not in self.refused)

    @property
    def adds(self) -> Decision | None:
        """How this admin can give the agent the repos now, if at all."""
        return next((decision for decision in self.offered if decision != "decline"), None)

    @property
    def closed(self) -> str | None:
        """All there is to say about a request that is over or waits for someone else."""
        over = isinstance(self.refused.get("decline"), RequestOver)
        return self.note if over or is_person_wait(self.request) else None

    @property
    def read_only_line(self) -> str | None:
        if not self.read_only:
            return None
        what = "this repo" if self.read_only == 1 else f"{self.read_only} of these repos"
        return f"This agent can only read {what}."

    def lines(self, escape: Callable[[str], str] = str) -> list[str]:
        lines = [f"Repo: {escape(name)}" for name in self.names]
        if self.read_only_line:
            lines.append(self.read_only_line)
        if self.unconnected:
            some = self.unconnected != 1
            lines.append(f"{self.unconnected} repo{'s need' if some else ' needs'} a connection.")
        if self.own_only:
            some = self.own_only != 1
            lines.append(
                f"{self.own_only} repo{'s are' if some else ' is'} connected for this agent only."
            )
        return [*lines, self.note] if self.note else lines


async def request_refusal(
    session: AsyncSession, request: GitHubAccessRequest | AccessRequest, *, now: datetime
) -> ValueError | None:
    """Why nobody can decide this request at `now`; None while it waits for an admin.

    It is the first step of `admin_choices`, and all that a Decline depends on. It reads the
    request, whether the release before queued its work, and that its person is still here: no
    repo, no agent and no access settings.
    """
    row = AccessRequest.model_validate(request)
    if is_person_wait(row):
        return ValueError(PERSON_WAIT_ERROR)
    if (
        row.status not in ("open", "waiting_github")
        or row.expires_at <= now
        or await left_open_by_release_before(session, row)
        or not await _in_tenant(session, row, row.requester_account_id)
    ):
        return RequestOver()
    return None


async def admin_choices(
    session: AsyncSession,
    request: GitHubAccessRequest | AccessRequest,
    *,
    account_id: uuid.UUID | None,
    now: datetime,
    agent: AgentState = "unknown",
) -> AdminChoices:
    """What `account_id` can decide about this request at `now`. Writes nothing.

    Approve holds the request, its repos and the deciding account. Connect omits the repo locks.
    Confirmation supplies its existing decision time. An `account_id` of None is an admin of the
    platform without an account. `agent` is what the caller learned before it took any lock.
    """
    row = AccessRequest.model_validate(request)
    every: tuple[Decision, ...] = ("approve", "connect", "decline")
    blocked = await request_refusal(session, row, now=now)
    if blocked is not None and is_person_wait(row):
        return AdminChoices(row, refused=dict.fromkeys(every, blocked), note=str(blocked))
    refused: dict[Decision, ValueError] = {}
    note: str | None = None
    if not await _is_admin(session, row, account_id):
        refused["approve"] = NotAnAdmin("Only an admin can approve this request.")
        refused["connect"] = NotAnAdmin("Only an admin can connect repos.")
        note = UNKNOWN_ADMIN_TEXT

    def refuse(error: ValueError, *decisions: Decision) -> None:
        for decision in decisions:
            refused.setdefault(decision, error)

    if blocked is not None:
        refuse(blocked, *every)
        return AdminChoices(row, refused=refused, note=str(blocked))
    if row.status == "waiting_github":
        refuse(RequestOver(), "approve", "connect")
        note = WAITING_TEXT
    elif agent == "gone" and blocked is None:
        refuse(ValueError(AGENT_GONE_TEXT), "approve", "connect")
        note = AGENT_GONE_TEXT
    repos = _AskedRepos()
    try:
        repos = await _asked_repos(session, row)
        if repos.needs_own:
            # Raises where the agent's own page would refuse to connect a repo too.
            await require_app_eligible_agent(
                session,
                tenant_id=row.tenant_id,
                agent_id=row.agent_id,
                agent_name=row.agent_name,
            )
            refuse(ValueError(OWN_CONNECTION_TEXT), "approve")
        elif repos.read_only or repos.unconnected:
            # Ahead of the agent's limits, which count once every repo can be added.
            refuse(ConnectFirst(), "approve")
        if "connect" not in refused:
            await planned_changes(
                session,
                tenant_id=row.tenant_id,
                agent_id=row.agent_id,
                agent_name=row.agent_name,
                adding=(*repos.addable, *repos.read_only),
            )
            if repos.needs_own:
                raise ValueError(OWN_CONNECTION_TEXT)
    except (AccessPolicyUnreadable, ValueError) as error:
        unreadable = isinstance(error, AccessPolicyUnreadable)
        refusal = ValueError(POLICY_UNREADABLE_REFUSAL) if unreadable else error
        if "connect" not in refused:
            note = str(refusal)
        refuse(refusal, "approve", "connect")
    return AdminChoices(
        row,
        addable=repos.addable,
        names=repos.names,
        own_only=repos.own_only,
        read_only=len(repos.read_only),
        unconnected=repos.unconnected,
        refused=refused,
        note=note,
    )


async def _is_admin(
    session: AsyncSession, request: AccessRequest, account_id: uuid.UUID | None
) -> bool:
    """Whether Daimon has this account down as an admin of the request's server."""
    if account_id is None:
        return False
    role = await session.scalar(
        select(Account.role).where(Account.id == account_id, Account.tenant_id == request.tenant_id)
    )
    return role == "admin"


async def _in_tenant(session: AsyncSession, request: AccessRequest, account_id: uuid.UUID) -> bool:
    found = await session.scalar(
        select(Account.id).where(Account.id == account_id, Account.tenant_id == request.tenant_id)
    )
    return found is not None


@dataclass(frozen=True)
class _AskedRepos:
    """The request's repos, by what an admin can do with them now."""

    addable: tuple[RepoChoice, ...] = ()
    read_only: tuple[RepoChoice, ...] = ()
    unconnected: int = 0
    names: tuple[str, ...] = ()
    own_only: int = 0
    #: The agent works in some channels only and has no connection of its own that can write to a
    #: repo. The server-wide connection that Connect makes is not for it.
    needs_own: bool = False


async def _asked_repos(session: AsyncSession, request: AccessRequest) -> _AskedRepos:
    panel = await load_grants_panel(
        session,
        tenant_id=request.tenant_id,
        agent_id=request.agent_id,
        agent_name=request.agent_name,
    )
    # Two repos can have one name here. The first counts, as where the agent asks for it.
    known: dict[str, RepoChoice] = {}
    for repo in panel.repos:
        known.setdefault(repo.full_name.casefold(), repo)
    stored = await github_access.list_authorized_repos(
        session, tenant_id=request.tenant_id, agent_id=request.agent_id
    )
    used = {
        repo.repo_id
        for repo in await github_access.list_agent_repos(
            session, tenant_id=request.tenant_id, agent_id=request.agent_id
        )
    }
    # A connection that can write may only be paused, and Connect can reach it again. And the
    # agent's own page doesn't connect a repo that the agent already uses, so it can't help there.
    own = {
        row.repo_full_name.casefold()
        for row in stored
        if row.scope_agent_id is not None
        and (row.repo_id in used or (row.status == "active" and row.max_access == "write"))
    }
    addable: list[RepoChoice] = []
    read_only: list[RepoChoice] = []
    needs_own = False
    for name in (name.casefold() for name in request.repo_names):
        repo = known.get(name)
        row = repo and await github_access.repo_for_agent(
            session, tenant_id=request.tenant_id, repo_id=repo.repo_id, agent_id=request.agent_id
        )
        if repo is None or row is None or not await _reaches(session, row):
            needs_own |= panel.pinned and name not in own
        elif repo.max_access == "write":
            addable.append(repo)
        else:
            needs_own |= panel.pinned and name not in own
            read_only.append(repo)
    public = await _server_names(session, request)
    return _AskedRepos(
        addable=tuple(addable),
        read_only=tuple(read_only),
        unconnected=len(request.repo_names) - len(addable) - len(read_only),
        names=tuple(
            public[repo.full_name.casefold()]
            for repo in (*addable, *read_only)
            if repo.full_name.casefold() in public
        ),
        own_only=sum(repo.full_name.casefold() not in public for repo in addable),
        needs_own=needs_own,
    )


async def _server_names(session: AsyncSession, request: AccessRequest) -> dict[str, str]:
    """The request's repos that the server's own connection reaches, by folded name. Only these
    names may be shown outside the agent's own settings."""
    asked = {name.casefold() for name in request.repo_names}
    names: dict[str, str] = {}
    for row in await github_access.list_authorized_repos(session, tenant_id=request.tenant_id):
        name = row.repo_full_name
        if name.casefold() in asked and await _reaches(session, row):
            names.setdefault(name.casefold(), name)
    return names


async def _reaches(session: AsyncSession, row: TenantGitHubRepo | AuthorizedRepo) -> bool:
    """Whether this connection still reaches its repo."""
    return row.status == "active" and installation_covers_repo(
        await get_app_installation(session, installation_id=row.installation_id),
        row.repo_full_name,
    )
