"""What an admin can decide about a GitHub request, and that each decision follows that answer.

A case saves real rows, asks `admin_choices`, and then makes every decision for real, each in a
savepoint of its own. The case states what is left after each decision that goes through; a
refused one leaves every row as it was. Connect stays accepted, though not offered, when every
repo can be added.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

import pytest
from daimon.core._models import (
    AgentGitHubGrant,
    AgentGitHubGrantDraft,
    GitHubAccessRequest,
    GitHubAppInstallation,
    TenantAccessPolicyRecord,
    TenantGitHubRepo,
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.github_request_cards import requester_card
from daimon.core.stores import github_access, github_app_installations, github_connect
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.github_access import HeldRepo
from daimon.core.stores.github_access_requests import grant_wake_key, request_access
from daimon.core.stores.github_connect import RepoConfirmation
from daimon.core.stores.github_panel_grants import GrantChange, activate_grants, planned_changes
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    decline_admin_request,
    finish_confirmed_requests,
)
from daimon.core.stores.github_request_choices import admin_choices
from daimon.core.stores.task_continuations import record_continuation
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

GONE = "This request is unavailable."
NOT_ADMIN = {
    "approve": "Only an admin can approve this request.",
    "connect": "Only an admin can connect repos.",
}
UNKNOWN_ADMIN = "Daimon doesn't know you as an admin yet. Send it a message, then try again."
CONNECT_FIRST = "Connect the repo first."
OWN_CONNECTION = (
    "This agent needs its own GitHub connection. In its Details, open GitHub repos, "
    "press Connect GitHub and add the repo. Then open this request again and press Approve. "
    "If it is your own request, ask the agent to continue."
)
PERSON = "This request isn't waiting for an admin."
CHANNELS = (
    "This agent only works in some channels, so it can't use the shared repos. "
    "Ask whoever runs Daimon here to connect repos for it."
)
THIRTEEN = (
    "Helper can use repos from up to 12 GitHub accounts or orgs, and this change would make it "
    "13. Nothing was saved."
)
READ_ONLY_TWO = (
    "Helper has read-only GitHub repos. Make them read-write or remove them before adding repos "
    "from another account or org."
)
LOST_DRAFT = "A repo is no longer connected here. Review your choices."
INVALID_DRAFT = "A change waiting to be saved can't be used. Review your choices."
UNREADABLE = (
    "The access settings here could not be read, so nothing was changed. "
    "Ask an admin to check them."
)
ONE_READ_ONLY = "This agent can only read this repo."
ONE_MISSING = "1 repo needs a connection."
ONE_OWN = "1 repo is connected for this agent only."


class Left(NamedTuple):
    """The request, and how many rows there are of all that a decision can write."""

    status: str
    approver: str | None
    grants: int = 0
    drafts: int = 0
    removals: int = 0
    audit: int = 0
    continuations: int = 0


@dataclass
class Scene:
    session: AsyncSession
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    admin_id: uuid.UUID
    member_id: uuid.UUID
    asker_id: uuid.UUID
    request_id: uuid.UUID = field(default_factory=uuid.uuid4)
    name: str = "Helper"
    viewer: str = "admin"
    late: bool = False
    # An installation's lock covers the whole database: scenes in two workers must not share one.
    installations: int = field(default_factory=lambda: uuid.uuid4().int % 10**9 * 100)

    async def connect(self, repo_id: int, name: str, *, own: bool = False, access: str = "write"):
        """Connect a repo, for this agent only when `own`."""
        await github_app_installations.upsert(
            self.session,
            installation_id=self.installations + repo_id,
            account_login=name.partition("/")[0],
            repo_full_names=[name],
        )
        scope = self.agent_id if own else None
        await make_tenant_github_repo(
            self.session,
            tenant_id=self.tenant_id,
            repo_id=repo_id,
            full_name=name,
            installation_id=self.installations + repo_id,
            scope_agent_id=scope,
        )
        await self.session.execute(
            update(TenantGitHubRepo)
            .where(TenantGitHubRepo.repo_id == repo_id, TenantGitHubRepo.scope_agent_id == scope)
            .values(max_access=access)
        )

    async def grant(self, repo_id: int, access: str = "write", *, working: bool = False) -> None:
        await github_access.stage_grant(
            self.session,
            tenant_id=self.tenant_id,
            agent_id=self.agent_id,
            repo_id=repo_id,
            baseline_access="read",
            ceiling_access=access,  # type: ignore[arg-type]
            granted_by_account_id=self.admin_id,
            is_working_repo=working,
            agent_name=self.name,
        )

    async def draft(
        self,
        repo_id: int,
        operation: str = "upsert",
        ceiling: str | None = "write",
        *,
        working: bool = False,
    ) -> None:
        """A change chosen for the agent and not saved yet."""
        self.session.add(
            AgentGitHubGrantDraft(
                tenant_id=self.tenant_id, agent_id=self.agent_id, repo_id=repo_id,
                operation=operation, baseline_access="read", ceiling_access=ceiling,
                is_working_repo=working,
            )
        )  # fmt: skip
        await self.session.flush()

    async def twelve_accounts(self) -> None:
        for number in range(1, 13):
            await self.connect(number, f"owner{number}/repo")
            await self.grant(number)

    async def ask(self, *repos: str, waits_for: Any = None) -> None:
        saved = await request_access(
            self.session, tenant_id=self.tenant_id, requester_account_id=self.asker_id,
            requester_platform_user_id="person", platform="discord", parent_channel_id="room",
            thread_id="thread", agent_id=self.agent_id, ma_agent_id="agent", agent_name=self.name,
            repo_name=repos[0], requested_work="Continue task", is_admin=False,
            required_ability="write", waits_for=waits_for,
        )  # fmt: skip
        self.request_id = saved.id
        await self.change(repo_names=list(repos))

    async def change(self, **values: Any) -> None:
        """Set columns of the saved request."""
        await self.session.execute(
            update(GitHubAccessRequest)
            .where(GitHubAccessRequest.id == self.request_id)
            .values(**values)
        )

    async def queued_by_release_before(self) -> None:
        """The request's work, under the key that the release before this one used."""
        await record_continuation(
            self.session, tenant_id=self.tenant_id, platform="discord", parent_channel_id="room",
            thread_id="thread", requester_account_id=self.asker_id,
            requester_external_user_id="person", target_ma_agent_id="agent", target_name=self.name,
            reason="github_access_ready", idempotency_key=grant_wake_key(self.request_id),
            requested_work="Continue task",
        )  # fmt: skip

    async def only_some_channels(self) -> None:
        await set_access_policy(
            self.session,
            tenant_id=self.tenant_id,
            policy=TenantAccessPolicy(agent_rules={"Helper": AgentRule(runs_in=("team",))}),
        )


Build = Callable[[Scene], Awaitable[None]]


def step(*repos: str, **ask: Any) -> Callable[[Build], Build]:
    """The case's rows, then the request for `repos`."""

    def with_request(build: Build) -> Build:
        async def run(scene: Scene) -> None:
            await build(scene)
            await scene.ask(*repos, **ask)

        return run

    return with_request


@step("acme/site")
async def connected(scene: Scene) -> None:
    await scene.connect(1, "acme/site")


@step("acme/new")
async def unknown_repo(scene: Scene) -> None:
    del scene


@step("acme/site", "acme/new", "acme/other")
async def one_of_three(scene: Scene) -> None:
    await scene.connect(1, "acme/site")


@step("acme/site")
async def own_read_limit(scene: Scene) -> None:
    """The server's own connection can write; the agent's own, which counts, can only read."""
    await scene.connect(1, "acme/site")
    await make_tenant_github_repo(
        scene.session, tenant_id=scene.tenant_id, repo_id=1, full_name="acme/site",
        installation_id=scene.installations + 1, scope_agent_id=scene.agent_id,
    )  # fmt: skip
    await scene.session.execute(
        update(TenantGitHubRepo)
        .where(TenantGitHubRepo.scope_agent_id == scene.agent_id)
        .values(max_access="read")
    )


@step("acme/secret")
async def own_read_limit_alone(scene: Scene) -> None:
    await scene.connect(1, "acme/secret", own=True, access="read")


async def _own_ended(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    await scene.connect(1, "acme/site", own=True)
    await scene.session.execute(
        update(TenantGitHubRepo)
        .where(TenantGitHubRepo.scope_agent_id == scene.agent_id)
        .values(status="revoked")
    )


@step("acme/site")
async def own_connection_ended(scene: Scene) -> None:
    """Another repo can have the name by now, so a confirmation may help."""
    await _own_ended(scene)


@step("acme/site")
async def own_connection_paused(scene: Scene) -> None:
    await scene.connect(1, "acme/site", own=True)
    await scene.session.execute(
        update(GitHubAppInstallation).values(suspended_at=datetime.now(UTC))
    )


@step("acme/site")
async def server_read_limit(scene: Scene) -> None:
    await scene.connect(1, "acme/site", access="read")


@step("acme/site")
async def paused_app(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    await scene.session.execute(
        update(GitHubAppInstallation).values(suspended_at=datetime.now(UTC))
    )


@step("acme/site")
async def some_channels(scene: Scene) -> None:
    """The server's connection is not for an agent that works in some channels only."""
    await scene.connect(1, "acme/site")
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_unknown_repo(scene: Scene) -> None:
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_own_ended(scene: Scene) -> None:
    await _own_ended(scene)
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_own_ended_in_use(scene: Scene) -> None:
    """The agent's own page doesn't connect a repo again that the agent already uses."""
    await scene.connect(1, "acme/site", own=True)
    await scene.grant(1)
    await scene.session.execute(update(TenantGitHubRepo).values(status="revoked"))
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_own_read(scene: Scene) -> None:
    await scene.connect(1, "acme/site", own=True, access="read")
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_own_read_in_use(scene: Scene) -> None:
    await scene.connect(1, "acme/site", own=True, access="read")
    await scene.grant(1, "read")
    await scene.only_some_channels()


@step("acme/site")
async def some_channels_own_paused(scene: Scene) -> None:
    await scene.connect(1, "acme/site", own=True)
    await scene.session.execute(
        update(GitHubAppInstallation).values(suspended_at=datetime.now(UTC))
    )
    await scene.only_some_channels()


@step("acme/new")
async def some_channels_missing_beside_a_shared_repo(scene: Scene) -> None:
    """Its own page refuses it as well while it uses a shared repo."""
    await scene.connect(1, "acme/shared")
    await scene.grant(1)
    await scene.only_some_channels()


@step("acme/own")
async def some_channels_with_a_shared_repo(scene: Scene) -> None:
    await scene.connect(1, "acme/shared")
    await scene.grant(1)
    await scene.connect(2, "acme/own", own=True)
    await scene.only_some_channels()


@step("owner13/repo")
async def thirteenth_account(scene: Scene) -> None:
    await scene.twelve_accounts()
    await scene.connect(13, "owner13/repo")


@step("acme/site")
async def reads_another_account(scene: Scene) -> None:
    await scene.connect(1, "other/docs", access="read")
    await scene.grant(1, "read")
    await scene.connect(2, "acme/site")


@step("acme/site")
async def lost_change(scene: Scene) -> None:
    """A repo chosen for the agent and not saved yet has lost its connection."""
    await scene.connect(1, "acme/site")
    await scene.draft(99)


@step("acme/site")
async def invalid_change(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    await scene.connect(2, "acme/docs")
    await scene.draft(2, ceiling=None)


@step("owner13/repo")
async def room_from_a_removal(scene: Scene) -> None:
    """A thirteenth account fits, because a waiting change takes one of the twelve away."""
    await scene.twelve_accounts()
    await scene.draft(5, "remove", None)
    await scene.connect(13, "owner13/repo")


@step("acme/new")
async def missing_over_a_limit(scene: Scene) -> None:
    """The waiting changes alone are over the limit, and the repo isn't connected either."""
    await scene.twelve_accounts()
    await scene.connect(13, "owner13/repo")
    await scene.draft(13)


@step("acme/own")
async def own_connection_alone(scene: Scene) -> None:
    await scene.connect(1, "acme/own", own=True)


@step("acme/site", "acme/own")
async def one_named_one_own(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    await scene.connect(2, "acme/own", own=True)


@step("acme/site")
async def own_and_server_wide(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    await scene.connect(1, "acme/site", own=True)


@step("acme/site")
async def own_beside_a_paused_server_connection(scene: Scene) -> None:
    """The server's connection has the name, but it no longer reaches the repo."""
    await scene.connect(1, "acme/site")
    await scene.session.execute(
        update(GitHubAppInstallation).values(suspended_at=datetime.now(UTC))
    )
    await github_app_installations.upsert(
        scene.session, installation_id=scene.installations + 5, account_login="acme",
        repo_full_names=["acme/site"],
    )  # fmt: skip
    await make_tenant_github_repo(
        scene.session, tenant_id=scene.tenant_id, repo_id=1, full_name="acme/site",
        installation_id=scene.installations + 5, scope_agent_id=scene.agent_id,
    )  # fmt: skip


def same_name(first: str, second: str) -> Build:
    """Two repos whose names differ only in case. The one with the lower id counts."""

    @step("acme/site")
    async def build(scene: Scene) -> None:
        await scene.connect(1, "acme/site", access=first)
        await scene.connect(2, "Acme/Site", access=second)

    return build


@step("acme/site")
async def unreadable_settings(scene: Scene) -> None:
    await scene.connect(1, "acme/site")
    scene.session.add(
        TenantAccessPolicyRecord(tenant_id=scene.tenant_id, policy={"agent_rules": "broken"})
    )
    await scene.session.flush()


def then(
    build: Build, *, viewer: str = "admin", late: bool = False, approved: bool = False,
    status: str = "open",
) -> Build:  # fmt: skip
    async def run(scene: Scene) -> None:
        await build(scene)
        scene.viewer, scene.late = viewer, late
        await scene.change(
            status=status, approved_by_account_id=scene.admin_id if approved else None
        )

    return run


@step("acme/site", waits_for="person")
async def own_sign_in(scene: Scene) -> None:
    await scene.connect(1, "acme/site")


SITE = ["Repo: acme/site"]
NEW = Left("open", None)
#: After each decision, for a request that nothing came before.
ADDED = Left("ready", "admin", grants=1, audit=3, continuations=1)
CONNECTS = Left("waiting_github", "admin", audit=1)
DECLINED = Left("declined", None)


def all_say(words: str) -> dict[str, str]:
    return dict.fromkeys(("approve", "connect", "decline"), words)


def both_say(words: str) -> dict[str, str]:
    return dict.fromkeys(("approve", "connect"), words)


class Case(NamedTuple):
    name: str
    build: Build
    lines: list[str]
    offered: list[str]
    #: The words of each refusal.
    refused: dict[str, str]
    #: What is left after each decision that goes through.
    done: dict[str, Left]
    #: What the case starts from.
    start: Left = NEW


def _open(name: str, build: Build, lines: list[str]) -> Case:
    """Every repo can be added."""
    done = {"approve": ADDED, "connect": CONNECTS, "decline": DECLINED}
    return Case(name, build, lines, ["approve", "decline"], {}, done)


def _needs(name: str, build: Build, lines: list[str]) -> Case:
    """A repo has to be connected first."""
    done = {"connect": CONNECTS, "decline": DECLINED}
    return Case(name, build, lines, ["connect", "decline"], {"approve": CONNECT_FIRST}, done)


def _needs_in_use(name: str, build: Build, lines: list[str]) -> Case:
    """The same, and the agent already uses the repo."""
    done = {
        "connect": Left("waiting_github", "admin", grants=1, audit=2),
        "decline": Left("declined", None, grants=1, audit=1),
    }
    refused, start = {"approve": CONNECT_FIRST}, Left("open", None, grants=1, audit=1)
    return Case(name, build, lines, ["connect", "decline"], refused, done, start)


def _needs_own(name: str, build: Build, lines: list[str]) -> Case:
    """A repo has to be connected for this agent alone: a server-wide connection won't count."""
    lines = [*lines, OWN_CONNECTION]
    return Case(name, build, lines, ["decline"], both_say(OWN_CONNECTION), {"decline": DECLINED})


def _over(name: str, build: Build, start: Left) -> Case:
    return Case(name, build, [GONE], [], all_say(GONE), {}, start)


#: Twelve grants, each with its audit event.
TWELVE = Left("open", None, grants=12, audit=12)
CASES = [
    _open("connected", connected, SITE),
    _needs("unknown", unknown_repo, [ONE_MISSING]),
    _needs("one-of-three", one_of_three, [*SITE, "2 repos need a connection."]),
    _needs("read-limit", own_read_limit, [*SITE, ONE_READ_ONLY]),
    _needs("read-limit-unnamed", own_read_limit_alone, [ONE_READ_ONLY]),
    _needs("own-ended", own_connection_ended, [ONE_MISSING]),
    _needs("own-paused", own_connection_paused, [ONE_MISSING]),
    _needs("server-read-limit", server_read_limit, [*SITE, ONE_READ_ONLY]),
    _needs("paused", paused_app, [ONE_MISSING]),
    _needs_own("some-channels", some_channels, [ONE_MISSING]),
    _needs_own("some-channels-unknown", some_channels_unknown_repo, [ONE_MISSING]),
    _needs_own("some-channels-own-ended", some_channels_own_ended, [ONE_MISSING]),
    _needs_own("some-channels-own-read", some_channels_own_read, [ONE_READ_ONLY]),
    _needs("some-channels-own-paused", some_channels_own_paused, [ONE_MISSING]),
    _needs_in_use("some-channels-own-ended-in-use", some_channels_own_ended_in_use, [ONE_MISSING]),
    _needs_in_use("some-channels-own-read-in-use", some_channels_own_read_in_use, [ONE_READ_ONLY]),
    Case(
        "some-channels-missing-shared", some_channels_missing_beside_a_shared_repo,
        [ONE_MISSING, CHANNELS], ["decline"], both_say(CHANNELS),
        {"decline": Left("declined", None, grants=1, audit=1)},
        Left("open", None, grants=1, audit=1),
    ),
    _open("own-unnamed", own_connection_alone, [ONE_OWN]),
    Case(
        "named-and-own", one_named_one_own, [*SITE, ONE_OWN], ["approve", "decline"], {},
        {"approve": Left("ready", "admin", grants=2, audit=5, continuations=1),
         "connect": CONNECTS, "decline": DECLINED},
    ),
    _open("own-and-server-wide", own_and_server_wide, SITE),
    _open("own-beside-paused", own_beside_a_paused_server_connection, [ONE_OWN]),
    _open("same-name-first-writes", same_name("write", "read"), SITE),
    _needs("same-name-first-reads", same_name("read", "write"), [*SITE, ONE_READ_ONLY]),
    Case(
        "some-channels-shared", some_channels_with_a_shared_repo, [ONE_OWN, CHANNELS],
        ["decline"], both_say(CHANNELS), {"decline": Left("declined", None, grants=1, audit=1)},
        Left("open", None, grants=1, audit=1),
    ),
    Case(
        "thirteenth", thirteenth_account, ["Repo: owner13/repo", THIRTEEN], ["decline"],
        both_say(THIRTEEN), {"decline": Left("declined", None, grants=12, audit=12)}, TWELVE,
    ),
    Case(
        "removal-makes-room", room_from_a_removal, ["Repo: owner13/repo"],
        ["approve", "decline"], {},
        {"approve": Left("ready", "admin", grants=12, removals=1, audit=16, continuations=1),
         "connect": Left("waiting_github", "admin", grants=12, drafts=1, audit=13),
         "decline": Left("declined", None, grants=12, drafts=1, audit=12)},
        Left("open", None, grants=12, drafts=1, audit=12),
    ),
    Case(
        "missing-over-a-limit", missing_over_a_limit, [ONE_MISSING, THIRTEEN], ["decline"],
        {"approve": CONNECT_FIRST, "connect": THIRTEEN},
        {"decline": Left("declined", None, grants=12, drafts=1, audit=12)},
        Left("open", None, grants=12, drafts=1, audit=12),
    ),
    Case(
        "read-only-two", reads_another_account, [*SITE, READ_ONLY_TWO], ["decline"],
        both_say(READ_ONLY_TWO), {"decline": Left("declined", None, grants=1, audit=1)},
        Left("open", None, grants=1, audit=1),
    ),
    Case(
        "lost-change", lost_change, [*SITE, LOST_DRAFT], ["decline"], both_say(LOST_DRAFT),
        {"decline": Left("declined", None, drafts=1)}, Left("open", None, drafts=1),
    ),
    Case(
        "invalid-change", invalid_change, [*SITE, INVALID_DRAFT], ["decline"],
        both_say(INVALID_DRAFT), {"decline": Left("declined", None, drafts=1)},
        Left("open", None, drafts=1),
    ),
    Case(
        "unreadable-settings", unreadable_settings, [UNREADABLE], ["decline"],
        both_say(UNREADABLE), {"decline": DECLINED},
    ),
    Case(
        "member", then(connected, viewer="member"), [*SITE, UNKNOWN_ADMIN], ["decline"],
        NOT_ADMIN, {"decline": DECLINED},
    ),
    Case(
        "nobody", then(connected, viewer="nobody"), [*SITE, UNKNOWN_ADMIN], ["decline"],
        NOT_ADMIN, {"decline": DECLINED},
    ),
    _over("past-deadline", then(connected, late=True), NEW),
    _over("ready", then(connected, status="ready", approved=True), Left("ready", "admin")),
    _over("cancelled", then(connected, status="cancelled"), Left("cancelled", None)),
    _over("declined", then(connected, status="declined"), DECLINED),
    _over("expired", then(connected, status="expired"), Left("expired", None)),
    Case(
        "waiting-github", then(connected, status="waiting_github", approved=True),
        [*SITE, "Waiting for GitHub confirmation."], ["decline"], both_say(GONE),
        {"decline": Left("declined", "admin")}, Left("waiting_github", "admin"),
    ),
    Case("own-sign-in", own_sign_in, [PERSON], [], all_say(PERSON), {}),
]  # fmt: skip


async def _rows(session: AsyncSession) -> list[Any]:
    """All that a decision can change."""
    await session.flush()
    names = (
        "github_access_requests",
        "agent_github_grants",
        "agent_github_grant_drafts",
        "agent_github_grant_removals",
        "task_continuations",
        "security_audit_events",
    )
    return [(await session.execute(text(f"SELECT * FROM {name}"))).all() for name in names]


async def _left(scene: Scene) -> Left:
    _, grants, drafts, removals, continuations, audit = map(len, await _rows(scene.session))
    row = (
        await scene.session.execute(
            text("SELECT status, approved_by_account_id FROM github_access_requests")
        )
    ).one()
    assert row.approved_by_account_id in (None, scene.admin_id)
    approver = "admin" if row.approved_by_account_id is not None else None
    return Left(row.status, approver, grants, drafts, removals, audit, continuations)


async def _scene(session: AsyncSession) -> Scene:
    tenant = await make_tenant(session, platform="discord")
    admin, member, asker = [await make_account(session, tenant=tenant) for _ in range(3)]
    await set_role(session, admin.id, Role.ADMIN)
    return Scene(session, tenant.id, uuid.uuid4(), admin.id, member.id, asker.id)


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
async def test_each_decision_follows_what_the_admin_is_offered(
    db_session: AsyncSession, case: Case
) -> None:
    scene = await _scene(db_session)
    await case.build(scene)
    db_session.expire_all()
    request = await db_session.scalar(select(GitHubAccessRequest))
    assert request is not None
    now = request.expires_at if scene.late else request.expires_at - timedelta(seconds=1)
    viewer = {"admin": scene.admin_id, "member": scene.member_id, "nobody": None}[scene.viewer]
    before = await _rows(db_session)
    assert await _left(scene) == case.start

    choices = await admin_choices(db_session, request, account_id=viewer, now=now)
    assert choices.lines() == case.lines
    assert list(choices.offered) == case.offered
    assert {decision: str(error) for decision, error in choices.refused.items()} == case.refused
    assert await _rows(db_session) == before, "asking changes nothing"

    account_id = viewer or uuid.uuid4()
    decide: dict[str, Callable[[], Awaitable[bool]]] = {
        "approve": lambda: approve_connected_request(
            db_session, tenant_id=scene.tenant_id, request_id=scene.request_id,
            account_id=account_id, now=now,
        ),
        "connect": lambda: approve_connection_request(
            db_session, tenant_id=scene.tenant_id, request_id=scene.request_id,
            account_id=account_id, now=now,
        ),
        "decline": lambda: decline_admin_request(
            db_session, tenant_id=scene.tenant_id, request_id=scene.request_id, now=now
        ),
    }  # fmt: skip
    assert {*case.refused, *case.done} == {*decide}
    for decision, run in decide.items():
        db_session.expire_all()
        attempt = await db_session.begin_nested()
        said: object
        try:
            said = await run()
        except ValueError as error:
            said = str(error)
        if decision in case.done:
            assert said is True, decision
            assert await _left(scene) == case.done[decision], decision
        else:
            words = case.refused[decision]
            assert said == (False if words == GONE else words), decision
            assert await _rows(db_session) == before, decision
        await attempt.rollback()


@pytest.mark.parametrize(
    ("build", "reason"),
    [
        (some_channels, OWN_CONNECTION),
        (some_channels_with_a_shared_repo, CHANNELS),
        (thirteenth_account, THIRTEEN),
        (reads_another_account, READ_ONLY_TWO),
        (lost_change, LOST_DRAFT),
        (invalid_change, INVALID_DRAFT),
        (unreadable_settings, UNREADABLE),
        (then(connected, viewer="member"), UNKNOWN_ADMIN),
    ],
    ids=[
        "own-connection", "some-channels", "thirteenth", "read-only-two", "lost-change",
        "invalid-change", "unreadable-settings", "unknown-admin",
    ],
)  # fmt: skip
async def test_an_admins_own_card_in_a_thread_says_what_is_in_the_way(
    db_session: AsyncSession, build: Build, reason: str
) -> None:
    """Everyone reads a thread, so the card names no repo."""
    scene = await _scene(db_session)
    await build(scene)
    db_session.expire_all()
    request = await db_session.scalar(select(GitHubAccessRequest))
    assert request is not None
    viewer = {"admin": scene.admin_id, "member": scene.member_id}[scene.viewer]
    choices = await admin_choices(db_session, request, account_id=viewer, now=datetime.now(UTC))
    card = requester_card(choices.request, choices=choices)
    assert card.public_text == f"Helper needs GitHub access\n{reason}"
    assert (card.text, card.primary, card.secondary) == (
        card.public_text, None, ("Cancel request",)
    )  # fmt: skip


@pytest.mark.parametrize(
    ("approver", "queued"),
    [("admin", True), ("admin", False), (None, True)],
    ids=["approved", "entry-deleted", "approver-erased"],
)
@pytest.mark.parametrize("decision", ["approve", "connect", "decline"])
async def test_any_decision_closes_a_request_that_the_release_before_finished(
    db_session: AsyncSession, decision: str, approver: str | None, queued: bool
) -> None:
    """Its work was queued then: it is not queued again, and no repo is added."""
    scene = await _scene(db_session)
    await then(connected, approved=approver is not None)(scene)
    if queued:
        await scene.queued_by_release_before()
    _, *before = rows = await _rows(db_session)
    db_session.expire_all()
    saved = await db_session.scalar(select(GitHubAccessRequest))
    assert saved is not None
    read = await admin_choices(db_session, saved, account_id=scene.admin_id, now=datetime.now(UTC))
    assert read.lines() == ["This request is unavailable."]
    assert read.offered == ()
    assert {name: str(error) for name, error in read.refused.items()} == all_say(GONE)
    assert await _rows(db_session) == rows, "asking changes nothing"
    request = {"tenant_id": scene.tenant_id, "request_id": scene.request_id}
    if decision == "decline":
        assert not await decline_admin_request(db_session, **request)
    else:
        approve = {"approve": approve_connected_request, "connect": approve_connection_request}
        assert not await approve[decision](db_session, **request, account_id=scene.admin_id)
    assert await _left(scene) == Left("ready", approver, continuations=int(queued))
    _, *after = await _rows(db_session)
    assert after == before


async def _confirm(scene: Scene, name: str, *, for_agent: bool) -> int:
    """The admin confirms the repo on GitHub, server-wide or for this agent alone."""
    session = scene.session
    installation = scene.installations + 50
    await github_app_installations.upsert(
        session, installation_id=installation, account_login="acme", repo_full_names=[name]
    )
    target = {"agent_id": scene.agent_id, "agent_name": scene.name} if for_agent else {}
    token = await github_connect.mint_invitation(
        session, tenant_id=scene.tenant_id, requester_account_id=scene.admin_id, **target
    )
    await github_connect.create_flow(
        session, invitation_hash=github_connect.digest(token), state=token, cookie="cookie",
        encrypted_verifier=b"x",
    )  # fmt: skip
    repo = RepoConfirmation(
        repo_id=1, owner_id=1, installation_id=installation, full_name=name, max_access="write"
    )
    assert await github_connect.confirm(
        session, state=token, cookie="cookie", github_user_id=17, repos=[repo]
    )
    invitation = await github_connect.invitation_after_confirm(
        session, github_connect.digest(token)
    )
    assert invitation is not None
    await github_connect.activate_confirmed_agent(session, invitation=invitation, repos=[repo])
    return await finish_confirmed_requests(
        session, tenant_id=scene.tenant_id, approved_by_account_id=scene.admin_id
    )


async def _press(scene: Scene, approve: Callable[..., Awaitable[bool]]) -> tuple[object, str]:
    """What the admin is told, and the request's status after the press."""
    attempt = await scene.session.begin_nested()
    said: object
    try:
        said = await approve(
            scene.session, tenant_id=scene.tenant_id, request_id=scene.request_id,
            account_id=scene.admin_id,
        )  # fmt: skip
        await attempt.commit()
    except ValueError as error:
        said = str(error)
        await attempt.rollback()
    return said, (await _left(scene)).status


@pytest.mark.parametrize(
    ("build", "name"),
    [(unknown_repo, "acme/new"), (server_read_limit, "acme/site"), (paused_app, "acme/site")],
    ids=["unknown", "read-only", "paused"],
)
async def test_an_accepted_connect_ends_with_the_confirmation(
    db_session: AsyncSession, build: Build, name: str
) -> None:
    scene = await _scene(db_session)
    await build(scene)
    assert await _press(scene, approve_connection_request) == (True, "waiting_github")
    assert await _confirm(scene, name, for_agent=False) == 1
    left = await _left(scene)
    assert (left.status, left.approver, left.grants, left.continuations) == ("ready", "admin", 1, 1)
    assert await _confirm(scene, name, for_agent=False) == 0
    assert await _left(scene) == left, "a second confirmation changes nothing"


@pytest.mark.parametrize(
    ("build", "name"),
    [
        (some_channels, "acme/site"),
        (some_channels_unknown_repo, "acme/site"),
        (some_channels_own_ended, "acme/site"),
        (some_channels_own_read, "acme/site"),
    ],
    ids=["connected", "unknown", "own-ended", "own-read"],
)
async def test_a_refused_connect_names_the_connection_that_helps(
    db_session: AsyncSession, build: Build, name: str
) -> None:
    """A server-wide confirmation would not end this request; the agent's own one does."""
    scene = await _scene(db_session)
    await build(scene)
    refused = (OWN_CONNECTION, "open")
    assert await _press(scene, approve_connection_request) == refused

    assert await _confirm(scene, name, for_agent=False) == 0
    assert await _press(scene, approve_connection_request) == refused
    assert await _press(scene, approve_connected_request) == refused

    # A Connect accepted by the release before opens the request again once, and then not again.
    await scene.change(status="waiting_github", approved_by_account_id=scene.admin_id)
    db_session.expire_all()
    assert await _confirm(scene, name, for_agent=False) == 0
    assert (await _left(scene)).status == "open"
    assert await _press(scene, approve_connection_request) == refused

    await _confirm(scene, name, for_agent=True)
    assert await _press(scene, approve_connected_request) == (True, "ready")
    left = await _left(scene)
    assert (left.approver, left.grants, left.continuations) == ("admin", 1, 1)


@pytest.mark.parametrize("approve", [approve_connected_request, approve_connection_request])
async def test_a_member_does_not_close_a_request_that_the_release_before_finished(
    db_session: AsyncSession, approve: Callable[..., Awaitable[bool]]
) -> None:
    scene = await _scene(db_session)
    await then(connected, approved=True)(scene)
    db_session.expire_all()
    before = await _rows(db_session)
    with pytest.raises(ValueError, match="^Only an admin can "):
        await approve(
            db_session, tenant_id=scene.tenant_id, request_id=scene.request_id,
            account_id=scene.member_id,
        )  # fmt: skip
    assert await _rows(db_session) == before


async def test_an_approval_grants_the_first_of_two_repos_with_one_name(
    db_session: AsyncSession,
) -> None:
    scene = await _scene(db_session)
    await same_name("write", "write")(scene)
    assert await approve_connected_request(
        db_session, tenant_id=scene.tenant_id, request_id=scene.request_id,
        account_id=scene.admin_id,
    )  # fmt: skip
    assert list(await db_session.scalars(select(AgentGitHubGrant.repo_id))) == [1]


@pytest.mark.parametrize(
    ("build", "words"),
    [(lost_change, LOST_DRAFT), (invalid_change, INVALID_DRAFT), (missing_over_a_limit, THIRTEEN)],
    ids=["lost", "invalid", "over-a-limit"],
)
async def test_saving_the_waiting_changes_refuses_what_a_review_refuses(
    db_session: AsyncSession, build: Build, words: str
) -> None:
    scene = await _scene(db_session)
    await build(scene)
    before = await _rows(db_session)
    with pytest.raises(ValueError) as refused:
        await activate_grants(
            db_session, tenant_id=scene.tenant_id, agent_id=scene.agent_id,
            account_id=scene.admin_id, agent_name=scene.name,
        )  # fmt: skip
    assert str(refused.value) == words
    assert await _rows(db_session) == before


async def test_a_new_working_repo_takes_the_place_of_the_saved_one(
    db_session: AsyncSession,
) -> None:
    scene = await _scene(db_session)
    agent = {"tenant_id": scene.tenant_id, "agent_id": scene.agent_id}
    await scene.connect(1, "acme/old")
    await scene.connect(2, "acme/new")
    await scene.grant(1, working=True)
    await scene.draft(2, working=True)
    held = await github_access.held_repos(db_session, **agent)
    first, second = scene.installations + 1, scene.installations + 2
    assert held == {1: HeldRepo(first, writes=True, working=True)}
    given = HeldRepo(second, writes=True, working=True)
    both = {1: HeldRepo(first, writes=True, working=False), 2: given}

    changes = await planned_changes(db_session, **agent, agent_name=scene.name)
    assert changes == (GrantChange(2, working=True),)
    assert github_access.with_held_repo(held, 2, given) == both

    assert await activate_grants(
        db_session, **agent, account_id=scene.admin_id, agent_name=scene.name
    )
    saved = await db_session.execute(
        text("SELECT repo_id, is_working_repo FROM agent_github_grants ORDER BY repo_id")
    )
    assert [tuple(row) for row in saved] == [(1, False), (2, True)]
    assert await github_access.held_repos(db_session, **agent) == both


async def test_a_confirmation_reopens_a_request_when_the_settings_cannot_be_read(
    db_session: AsyncSession,
) -> None:
    scene = await _scene(db_session)
    await scene.connect(2, "acme/docs")
    await scene.grant(2)
    await scene.draft(2, "remove", None)
    await then(unreadable_settings, status="waiting_github", approved=True)(scene)
    db_session.expire_all()
    _, *before = await _rows(db_session)
    assert await _left(scene) == Left("waiting_github", "admin", grants=1, drafts=1, audit=1)

    resumed = await finish_confirmed_requests(
        db_session, tenant_id=scene.tenant_id, approved_by_account_id=scene.admin_id
    )
    assert resumed == 0
    assert await _left(scene) == Left("open", None, grants=1, drafts=1, audit=1)
    _, *after = await _rows(db_session)
    assert after == before, "grants, waiting changes, removals, continuations and audit"


async def test_a_confirmation_closes_a_request_that_the_release_before_queued(
    db_session: AsyncSession,
) -> None:
    """It is not opened again, so it keeps its approver."""
    scene = await _scene(db_session)
    await then(connected, status="waiting_github", approved=True)(scene)
    await scene.queued_by_release_before()
    db_session.expire_all()
    _, *before = await _rows(db_session)
    resumed = await finish_confirmed_requests(
        db_session, tenant_id=scene.tenant_id, approved_by_account_id=scene.admin_id
    )
    assert resumed == 0
    assert await _left(scene) == Left("ready", "admin", continuations=1)
    _, *after = await _rows(db_session)
    assert after == before


async def test_a_confirmation_passes_over_a_missing_repo_and_reports_a_reached_limit(
    db_session: AsyncSession,
) -> None:
    """One admin confirms on GitHub while several of their requests wait for it."""
    missing = await _scene(db_session)
    await missing_over_a_limit(missing)
    added = replace(missing, agent_id=uuid.uuid4(), name="Second")
    await added.connect(20, "acme/site")
    await added.ask("acme/site")
    full = replace(missing, agent_id=uuid.uuid4(), name="Third")
    for number in range(1, 13):
        await full.grant(number)
    await full.ask("owner13/repo")
    # Requests are finished in the order of their ids: the one whose repo is missing goes first.
    for number, scene in enumerate((missing, added, full), 1):
        await scene.change(id=uuid.UUID(int=number))
        scene.request_id = uuid.UUID(int=number)

    async def wait_for_github(*scenes: Scene) -> None:
        for scene in scenes:
            await scene.change(status="waiting_github", approved_by_account_id=scene.admin_id)
        db_session.expire_all()

    async def confirm() -> int:
        return await finish_confirmed_requests(
            db_session, tenant_id=missing.tenant_id, approved_by_account_id=missing.admin_id
        )

    async def saved() -> list[tuple[str, bool, int, int]]:
        """Each request's status, whether it is approved, and its agent's grants and drafts."""
        await db_session.flush()
        rows = await db_session.execute(
            text(
                "SELECT r.status, r.approved_by_account_id IS NOT NULL,"
                " (SELECT count(*) FROM agent_github_grants g WHERE g.agent_id = r.agent_id),"
                " (SELECT count(*) FROM agent_github_grant_drafts d WHERE d.agent_id = r.agent_id)"
                " FROM github_access_requests r ORDER BY r.id"
            )
        )
        return [tuple(row) for row in rows]

    await wait_for_github(missing, added)
    assert await confirm() == 1
    after_first = [("open", False, 12, 1), ("ready", True, 1, 0), ("open", False, 12, 0)]
    assert await saved() == after_first

    await wait_for_github(missing, full)
    attempt = await db_session.begin_nested()
    with pytest.raises(github_access.InstallationLimitError) as reached:
        await confirm()
    await attempt.rollback()
    assert str(reached.value) == THIRTEEN.replace("Helper", "Third")
    assert [row[0] for row in await saved()] == ["waiting_github", "ready", "waiting_github"]
