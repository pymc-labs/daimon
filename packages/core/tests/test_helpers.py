"""Helper turns: their conversation key and the words a refused helper sends back."""

import asyncio
import contextlib
import shlex
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import anthropic
import httpx
import pytest
from daimon.core.confirmation import AskedBy
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.helper_mounts import Mounted, mount_files
from daimon.core.helpers import (
    MAX_LISTED,
    _in_thread,  # pyright: ignore[reportPrivateUsage]
    helper_message,
    helper_thread_key,
    refusal_words,
    serve_helpers,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import matching_turn
from daimon.core.media.files import WorkspaceFile
from daimon.core.session_ports_compat import session_scope
from daimon.core.stores.domain import (
    HelperAskRow,
    HelperFolderFileRow,
    Role,
    TurnOriginRow,
    UploadedFile,
)
from daimon.core.turn.admission import Admission
from daimon.core.turn.ceiling import ceiling_error, helper_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import SpendLimitPassed
from daimon.core.turn.provider_actions import (
    NativeActionResponse,
    ProviderActionContext,
    ProviderActionPrompt,
    ProviderActionRequester,
)
from daimon.core.turn_origin import current_origin_id
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 2, tzinfo=UTC)

#: Documented: the 400 a workspace over its own usage limit answers.
OUT_OF_BUDGET = anthropic.BadRequestError(
    "limit",
    response=httpx.Response(
        400,
        request=httpx.Request("POST", "https://api.anthropic.com/v1/sessions"),
        json={
            "error": {
                "type": "invalid_request_error",
                "message": "You have reached your specified workspace API usage limits.",
            }
        },
    ),
    body=None,
)


def _origin(*, helper_of: uuid.UUID | None) -> TurnOriginRow:
    return TurnOriginRow(
        id=uuid.uuid4(),
        tenant_id=uuid.UUID(int=1),
        account_id=uuid.uuid4(),
        platform="slack",
        parent_channel_id="C1",
        thread_id="1.2",
        responder_ma_agent_id="ag_argon",
        responder_name="argon",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=NOW,
        expires_at=NOW + timedelta(minutes=10),
        helper_of=helper_of,
    )


def test_each_helper_keeps_its_own_conversation_per_thread() -> None:
    keys = {
        helper_thread_key("t1", "ag_a"),
        helper_thread_key("t1", "ag_b"),
        helper_thread_key("t2", "ag_a"),
    }
    assert len(keys) == 3
    assert helper_thread_key("t1", "ag_a") != "t1", "never the asking agent's own session"


@pytest.mark.parametrize(
    ("error", "words"),
    [
        (AdmissionDenied(reason="cap_exceeded"), "argon can't run for this person: the person"),
        (AdmissionDenied(reason="backend_unsupported"), "its model provider can't run it here"),
        (UserFacingError("Sign in to GitHub first."), "argon can't run: Sign in to GitHub"),
        (AdmissionDenied(reason="provider_daily_cap_reached"), "today's budget for its model is"),
        (ceiling_error(), "argon ran out of time before it finished."),
        (
            TurnError(kind="upstream", message="boom", cause=SpendLimitPassed(Decimal(50))),
            "argon was stopped: it passed the $0.50 spending limit for one reply.",
        ),
        (
            TurnError(kind="upstream", message="boom", cause=OUT_OF_BUDGET),
            "argon stopped before it finished. Daimon has reached its usage limit.",
        ),
        (RuntimeError("boom"), "argon stopped with an error before it answered."),
    ],
)
def test_a_refused_helper_tells_the_asking_agent_why(error: Exception, words: str) -> None:
    assert words in refusal_words(error, "argon")
    assert "boom" not in refusal_words(error, "argon"), "internal errors stay in the logs"


def test_helpers_run_out_of_time_before_the_turn_that_asked_does() -> None:
    long, short = NOW + timedelta(minutes=45), NOW + timedelta(minutes=5)
    assert helper_deadline(long, now=NOW) == long - timedelta(minutes=3)
    assert helper_deadline(short, now=NOW) == short - timedelta(minutes=1), "a fifth of it"
    past = NOW - timedelta(minutes=1)
    assert helper_deadline(past, now=NOW) == past, "a turn out of time gives none back"


async def test_only_a_persons_own_turns_serve_helpers() -> None:
    # A routine's turn returns before it touches anything.
    async with serve_helpers(
        cast(TurnDeps, None),
        cast(Admission, None),
        origin="routine",
        deadline=None,
        confirm_write=None,
        provider_action=None,
    ):
        pass


@pytest.mark.parametrize(("ask_agents", "served"), [(False, False), (True, True)])
async def test_a_turn_serves_asks_only_while_ask_agents_is_on(
    ask_agents: bool, served: bool
) -> None:
    """Off, and asking no copies, the turn reads nothing; on, it goes on to read its origin."""
    admission = SimpleNamespace(
        grant=SimpleNamespace(human_invocation=True, asked_by=None),
        request=SimpleNamespace(tenant_id=uuid.uuid4(), platform="slack"),
        backend_revision=None,
        agent=SimpleNamespace(multiagent=None),
        feature_on=lambda key: ask_agents if key == "ask_agents" else True,
    )
    reads: list[str] = []

    def sessionmaker() -> Any:
        reads.append("origin")
        raise LookupError

    token = current_origin_id.set(uuid.uuid4())
    try:
        with contextlib.suppress(LookupError):
            async with serve_helpers(
                cast(TurnDeps, SimpleNamespace(sessionmaker=sessionmaker)),
                cast(Admission, admission),
                origin="chat",
                deadline=None,
                confirm_write=None,
                provider_action=None,
            ):
                pass
    finally:
        current_origin_id.reset(token)
    assert bool(reads) is served


def test_a_helpers_turn_is_found_by_its_own_session_thread() -> None:
    helper = _origin(helper_of=uuid.uuid4())
    agent = derive_agent_uuid(tenant_id=helper.tenant_id, ma_agent_id="ag_argon")
    key = helper_thread_key("1.2", "ag_argon")

    assert (helper.thread_id, helper.session_thread_id) == ("1.2", key)
    assert _origin(helper_of=None).session_thread_id == "1.2"
    assert matching_turn([helper], tenant_id=helper.tenant_id, agent_id=agent, thread_id=key)
    assert not matching_turn(
        [helper], tenant_id=helper.tenant_id, agent_id=agent, thread_id="1.2"
    ), "a helper's turn never answers for the asking thread's own session"


async def test_a_helpers_provider_prompts_go_to_the_asking_thread() -> None:
    seen: list[ProviderActionPrompt] = []

    async def hook(prompt: ProviderActionPrompt) -> NativeActionResponse | None:
        seen.append(prompt)
        return None

    requester = ProviderActionRequester("slack", helper_thread_key("1.2", "ag_argon"), "U1")
    context = ProviderActionContext(cast(Any, None), cast(Any, None), "root", requester, NOW)
    placed = _in_thread(hook, "1.2", lambda: AskedBy(name="Data agent"))

    assert placed is not None and _in_thread(None, "1.2", lambda: None) is None
    await placed(ProviderActionPrompt(cast(Any, None), context, cast(Any, None)))
    [prompt] = seen
    assert prompt.context.requester == ProviderActionRequester("slack", "1.2", "U1")
    assert prompt.asked_by == AskedBy(name="Data agent"), "the card says which helper asked"


def _asked_with(*files: UploadedFile) -> HelperAskRow:
    return HelperAskRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        origin_id=uuid.uuid4(),
        helper_agent_id="ag_argon",
        helper_name="argon",
        message="look",
        status="running",
        reply=None,
        created_at=NOW,
        finished_at=None,
        files=list(files),
        files_token="tok",
    )


def test_a_hostile_file_name_cannot_inject_into_the_helpers_curl_line() -> None:
    """The helper pastes the download line into a shell, so a name never reaches it as code."""
    name = '報告 "x" $(id); `id`.pdf'
    ask = _asked_with(UploadedFile(id="h1", name=name, size=1))

    text = helper_message("lead", ask, "https://daimon.example")

    [line] = [ln.strip() for ln in text.splitlines() if ln.strip().startswith("curl -sS -o")]
    words = shlex.split(line)
    assert words[:3] == ["curl", "-sS", "-o"], "the line is one curl command"
    assert len(words) == 5 and words[4] == "https://daimon.example/helper-files/tok/h1", (
        "the name is a single word to the shell, so nothing in it runs"
    )
    assert not set(words[3]) & set('$`"; '), "and it holds no shell characters"


def test_a_helper_given_many_files_is_shown_the_first_and_told_how_many_more() -> None:
    names = [f"{n:02}.txt" for n in range(MAX_LISTED + 3)]
    ask = _asked_with(*(UploadedFile(id=name, name=name, size=1) for name in names))
    folder = [
        HelperFolderFileRow(path=n, size=1, sha256="", ask_id=None, updated_at=NOW) for n in names
    ]
    last, first_cut = names[MAX_LISTED - 1], names[MAX_LISTED]

    def told(mounted: Mounted | None = None) -> str:
        return helper_message("lead", ask, "https://daimon.example", folder=folder, mounted=mounted)

    for text, more in (
        (told(), "and 3 more\n"),
        (told(Mounted(paths=tuple(names))), "and 3 more beside them\n"),
        (told(Mounted(left_out=tuple(names))), "and 3 more.\n"),
    ):
        assert last in text and first_cut not in text and more in text


async def test_a_file_that_is_gone_is_named_and_a_stopped_helper_gets_no_more() -> None:
    async def gone() -> bytes | None:
        return None

    scope = session_scope(tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), call_site="test")
    deps, stopped = deps_for(build_fake_anthropic(MARouter().dispatch)), asyncio.Event()

    async def mount() -> Mounted:
        return await mount_files(
            deps,
            "sess_1",
            [WorkspaceFile("gone.txt", 1, gone)],
            ask_id=uuid.uuid4(),
            scope=scope,
            delete_after=NOW,
            cancel=stopped,
        )

    assert await mount() == Mounted(left_out=("gone.txt",))
    stopped.set()
    assert await mount() == Mounted()


async def test_a_helpers_turn_is_guarded_by_its_own_self_hosted_model(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A Claude helper whose own model is self-hosted runs with no side call to Anthropic."""
    from types import SimpleNamespace

    from daimon.core.anthropic_guard import anthropic_disabled
    from daimon.core.helpers import _Desk  # pyright: ignore[reportPrivateUsage]
    from daimon.core.stores import agent_backends
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session, platform="slack")
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_helper"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="helper",
        preview_digest="d",
    )
    await db_session.commit()
    desk = _Desk(
        deps=cast(TurnDeps, SimpleNamespace(sessionmaker=db_session_factory)),
        request=cast(
            Any,
            SimpleNamespace(
                tenant_id=tenant.id, platform="slack", channel_id="C", external_user_id="U"
            ),
        ),
        origin=_origin(helper_of=None),
        asker_name="lead",
        deadline=NOW,
        confirm_write=None,
        provider_action=None,
    )
    ask = SimpleNamespace(helper_agent_id="agent_helper", conversation="agent_helper", lane=None)
    async with desk._provider_context(cast(Any, ask)):  # pyright: ignore[reportPrivateUsage]
        assert anthropic_disabled()
