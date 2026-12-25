from __future__ import annotations

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID

import click
import pytest
from click.testing import CliRunner as ClickRunner
from daimon.adapters.cli import main as cli_main
from daimon.adapters.cli.commands import mcp_erasure
from daimon.adapters.cli.main import app
from daimon.core.config import Settings
from daimon.core.stores import accounts, erasure_work, tenants
from daimon.testing.factories import make_account, make_erasure_receiver, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

_PENDING = ["mcp", "identity-erasure-pending"]
_ACKNOWLEDGE = ["mcp", "identity-erasure-acknowledge"]
_REQUEST = "3732b570-4f02-562a-86b0-cf1b31cef65b"
_DISPLAY = (
    "Request 3732b570-4f02-562a-86b0-cf1b31cef65b\n"
    "Workspace discord:1\nServer records\nIssuer daimon\nOrigin https://records.example:443\n"
)
_PREVIEW = b'{"v":1,"op":"preview","erased":false,"counts":{}}'
_ERASE = b'{"v":1,"op":"erase","erased":true,"counts":{}}'
_READ_FAILED = "I couldn't read all outstanding erasure requests. Please try again.\n"
_ACK_READ_FAILED = "I couldn't read this erasure request. Please try again.\n"
_UNCERTAIN = "I couldn't confirm the acknowledgement. Check the request again before retrying.\n"
_MISSING = "No outstanding erasure request has that ID. Nothing was changed.\n"
_ALREADY_ACKNOWLEDGED = "This request was already acknowledged. Nothing was changed.\n"
_LIVE = "This account still exists. No erasure request was closed.\n"
_SECRET = "synthetic-private-input"
_ESCAPED_SERVER = r"records\"\\\n\u001b\u200b café"
_SERVER = 'records"\\\n\x1b\u200b café'


@pytest.fixture
def operator(db_clean, db_nullpool_engine, monkeypatch, request):
    settings = Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://example@database.invalid/example"},
        cli={"local_user": "example-operator"},
        anthropic={"api_key": None},
        crypto={"keys": (), "allow_plaintext": False},
        mcp={"jwt_secret": None, "public_url": None},
        mcp_identity={"signing_key": None, "servers": getattr(request, "param", [])},
    )
    monkeypatch.setattr(mcp_erasure, "load_settings", lambda: settings)
    monkeypatch.setattr(mcp_erasure, "build_engine", lambda *_args, **_kwargs: db_nullpool_engine)
    monkeypatch.setattr(
        mcp_erasure, "sys", SimpleNamespace(stdin=SimpleNamespace(isatty=lambda: True))
    )
    return async_sessionmaker(db_nullpool_engine, expire_on_commit=False)


async def _seed(
    sessions,
    account=1,
    *,
    server="records",
    origin="https://records.example:443",
    op="preview",
    live=False,
    remove_tenant=False,
):
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        identity = await make_account(session, id=UUID(int=account), tenant=tenant)
        work = await erasure_work.ensure_work(
            session,
            account_id=identity.id,
            workspace="discord:1",
            server=server,
            issuer="daimon",
            origin=origin,
        )
        if not live:
            await accounts.delete_account(session, account_id=identity.id)
        if remove_tenant:
            await tenants.delete_tenant(session, tenant_id=tenant.id, doors=())
        if op == "erase":
            assert await erasure_work.apply_answer(session, work=work, body=_PREVIEW)
            work = await erasure_work.get_pending(session, request_id=work.request_id)
        return work


async def _state(sessions, work):
    async with sessions() as session:
        return await erasure_work.get_pending(session, request_id=work.request_id)


def _invoke(*args, input=None):
    return CliRunner().invoke(app, list(args), input=input)


def _registration(name, url):
    return {
        "name": name,
        "url": url,
        "issuer": "daimon",
        "audience": name,
        "workspaces": ["discord:1"],
        "door": {"tools": [], "erasure": True},
    }


@pytest.mark.parametrize(
    "operator",
    [
        [
            _registration("records", "https://records.example/mcp"),
            _registration("records-other", "https://other.example:9443/daimon/v1/erasure"),
        ]
    ],
    indirect=True,
)
def test_pending_lists_every_outstanding_request(operator, monkeypatch):
    sessions = operator

    async def seed():
        await _seed(sessions, 2, op="erase", remove_tenant=True)
        async with sessions.begin() as writer:
            target = await make_tenant(writer, workspace_id="1")
            account = await make_account(writer, id=UUID(int=1), tenant=target)
            await tenants.delete_tenant(
                writer, tenant_id=target.id, doors=(make_erasure_receiver(),)
            )
        async with sessions() as reader:
            pending = await erasure_work.for_account(reader, account_id=account.id)
            assert tuple(str(item.request_id) for item in pending) == (_REQUEST,), (
                "the pending command lists a request saved by actual tenant deletion"
            )
            (first,) = pending
        await _seed(sessions, 3, server="records-other", origin="https://other.example:9443")
        await _seed(sessions, 4, live=True)
        await _seed(sessions, 5, server="missing", origin="https://missing.example:443")
        closed = await _seed(sessions, 6)
        async with sessions.begin() as session:
            assert (
                await erasure_work.acknowledge(session, work=closed, local_user="example-operator")
                == "recorded"
            )

        return first

    first = asyncio.run(seed())
    pending_ids = erasure_work.pending_ids

    async def advance_after_selection(session):
        ids = await pending_ids(session)
        async with sessions.begin() as writer:
            assert await erasure_work.apply_answer(writer, work=first, body=_PREVIEW)
        return ids

    monkeypatch.setattr(erasure_work, "pending_ids", advance_after_selection)
    result = _invoke(*_PENDING)
    assert (result.exit_code, result.stderr) == (0, "")
    assert result.stdout == (
        _DISPLAY + "Waiting for preview. Daimon will retry automatically.\n\n"
        "Request 4a5d3e60-e25c-50d3-8bee-8765ee58bf39\n"
        "Workspace discord:1\nServer records-other\nIssuer daimon\nOrigin https://other.example:9443\n"
        "Waiting for preview. The receiver's registration conflicts with another destination.\n\n"
        "Request b528a884-09dd-59a8-9a2b-813ada110a62\n"
        "Workspace discord:1\nServer records\nIssuer daimon\nOrigin https://records.example:443\n"
        "Waiting for erase confirmation. Daimon will retry automatically.\n\n"
        "Request cff7da67-765f-53e6-bda6-7c1065695dbb\n"
        "Workspace discord:1\nServer missing\nIssuer daimon\nOrigin https://missing.example:443\n"
        "Waiting for preview. The receiver is no longer registered.\n"
    )
    assert asyncio.run(_state(sessions, first)).op == "erase"


@pytest.mark.parametrize("failure", ["empty", "snapshot", "cleanup", "config"])
def test_pending_empty_is_distinct_from_failed_read(operator, monkeypatch, failure):
    sessions = operator
    if failure == "empty":
        result = _invoke(*_PENDING)
        assert (result.exit_code, result.stdout, result.stderr) == (
            0,
            "No account erasures are waiting for a connected server.\n",
            "",
        )
        return

    first = asyncio.run(_seed(sessions))
    second = asyncio.run(_seed(sessions, 2))
    if failure == "snapshot":

        async def corrupt():
            async with sessions.begin() as session:
                await session.execute(
                    text("UPDATE erasure_work SET issuer = :value WHERE request_id = :request"),
                    {"value": _SECRET, "request": second.request_id},
                )

        asyncio.run(corrupt())
    else:

        def fail(*_args):
            raise RuntimeError(_SECRET)

        if failure == "config":
            monkeypatch.setattr(mcp_erasure, "load_settings", fail)
        else:

            class FailedExit(AsyncSession):
                async def __aexit__(self, *exc):
                    await super().__aexit__(*exc)
                    fail()

            monkeypatch.setattr(
                mcp_erasure,
                "async_sessionmaker",
                lambda engine, **kwargs: async_sessionmaker(engine, class_=FailedExit, **kwargs),
            )

    result = _invoke(*_PENDING)
    assert (result.exit_code, result.stdout, result.stderr) == (1, "", _READ_FAILED)
    assert asyncio.run(_state(sessions, first)) == first


def test_pending_exposes_only_the_reviewed_fields(operator):
    sessions = operator
    asyncio.run(_seed(sessions, server=_SERVER))
    result = _invoke(*_PENDING)
    assert (result.exit_code, result.stderr) == (0, "")
    assert result.stdout == (
        "Request 88b0403f-68b1-59d3-a07a-3a54af12a90a\n"
        "Workspace discord:1\n"
        r"Server records\"\\\n\u001b\u200b café"
        "\n"
        "Issuer daimon\nOrigin https://records.example:443\n"
        "Waiting for preview. The receiver is no longer registered.\n"
    )


@pytest.mark.parametrize(
    ("op", "status"),
    [
        ("preview", "Waiting for preview."),
        ("erase", "Waiting for erase confirmation."),
    ],
)
def test_acknowledge_displays_then_closes_one_request(operator, op, status):
    sessions = operator
    work = asyncio.run(_seed(sessions, server=_SERVER, op=op, remove_tenant=True))
    other = asyncio.run(_seed(sessions, 2))

    async def clock():
        async with sessions() as session:
            return await session.scalar(text("SELECT clock_timestamp()"))

    before = asyncio.run(clock())
    result = _invoke(*_ACKNOWLEDGE, str(work.request_id), input="y\n")
    after = asyncio.run(clock())
    assert (result.exit_code, result.stderr) == (0, "")
    assert result.stdout == (
        "Request 88b0403f-68b1-59d3-a07a-3a54af12a90a\n"
        f"Workspace discord:1\nServer {_ESCAPED_SERVER}\nIssuer daimon\n"
        f"Origin https://records.example:443\n{status} The receiver is no longer registered.\n"
        f'"{_ESCAPED_SERVER}" has not confirmed deletion of this account\'s records. '
        "Close this request without confirmation? [y/N]: y\n"
        f'Recorded the acknowledgement for "{_ESCAPED_SERVER}". '
        "Deletion at that receiver remains unconfirmed.\n"
    )

    async def audit():
        async with sessions() as session:
            return (
                await session.execute(
                    text(
                        "SELECT account_id, workspace, server, issuer, origin, op, acknowledged_by, "
                        "acknowledged_at, SESSION_USER FROM erasure_work WHERE request_id = :request"
                    ),
                    {"request": work.request_id},
                )
            ).one()

    account, workspace, server, issuer, origin, saved_op, by, at, login = asyncio.run(audit())
    assert (account, workspace, server, issuer, origin, saved_op) == (
        None,
        "discord:1",
        _SERVER,
        "daimon",
        "https://records.example:443",
        op,
    )
    assert json.loads(by) == [login, "example-operator"]
    assert before <= at <= after
    assert asyncio.run(_state(sessions, other)) == other


@pytest.mark.parametrize(
    ("state", "diagnostic"),
    [
        ("missing", _MISSING),
        ("confirmed", _MISSING),
        ("live", _LIVE),
        ("acknowledged", _ALREADY_ACKNOWLEDGED),
    ],
)
def test_acknowledge_refuses_unavailable_work(operator, state, diagnostic):
    sessions = operator

    async def seed():
        if state == "missing":
            return
        work = await _seed(
            sessions, op="erase" if state == "confirmed" else "preview", live=state == "live"
        )
        async with sessions.begin() as session:
            if state == "confirmed":
                assert await erasure_work.apply_answer(session, work=work, body=_ERASE)
            elif state == "acknowledged":
                assert (
                    await erasure_work.acknowledge(
                        session, work=work, local_user="example-operator"
                    )
                    == "recorded"
                )

    asyncio.run(seed())
    result = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (result.exit_code, result.stdout, result.stderr) == (1, "", diagnostic)


@pytest.mark.parametrize(
    "case",
    ["decline", "interrupt", "ctrl-c", "pipe", "bad-id", "missing-id", "yes", "force", "extra"],
)
def test_acknowledge_requires_interactive_confirmation(operator, monkeypatch, case):
    sessions = operator
    work = asyncio.run(_seed(sessions))
    if case == "pipe":
        mcp_erasure.sys.stdin = SimpleNamespace(isatty=lambda: False)
    arguments = {
        "bad-id": ["invalid"],
        "missing-id": [],
        "yes": [_REQUEST, "--yes"],
        "force": [_REQUEST, "--force"],
        "extra": [_REQUEST, _REQUEST],
    }.get(case, [_REQUEST])
    if case in ("interrupt", "ctrl-c"):
        monkeypatch.setattr(cli_main.sys, "argv", ["daimon", *_ACKNOWLEDGE, _REQUEST])
        interrupt = Mock(side_effect=KeyboardInterrupt)

        def ctrl_c():
            with patch("click.termui.visible_prompt_func", interrupt):
                cli_main.main()

        callback = ctrl_c if case == "ctrl-c" else cli_main.main
        result = ClickRunner().invoke(
            click.Command("daimon", callback=callback),
            input="y\n" if case == "ctrl-c" else "",
        )
        if case == "ctrl-c":
            interrupt.assert_called_once()
            assert "Close this request without confirmation?" in result.stdout
    else:
        result = _invoke(*_ACKNOWLEDGE, *arguments, input="n\n" if case == "decline" else "y\n")
    if case == "pipe":
        assert (result.exit_code, result.stdout, result.stderr) == (
            1,
            _DISPLAY + "Waiting for preview. The receiver is no longer registered.\n",
            "Acknowledgement requires an interactive terminal. Nothing was changed.\n",
        )
    elif case in ("decline", "interrupt", "ctrl-c"):
        assert result.exit_code == 1
        assert result.stdout.startswith(_DISPLAY)
        if case == "decline":
            assert (result.stdout.splitlines()[-1], result.stderr) == ("aborted", "")
        else:
            assert result.stderr == "Aborted!\n"
    else:
        assert result.exit_code == 2
        expected = {
            "bad-id": "is not a valid UUID",
            "missing-id": "Missing argument",
            "yes": "No such option: --yes",
            "force": "No such option: --force",
            "extra": "Got unexpected extra argument",
        }[case]
        assert expected in click.unstyle(result.stderr)
    assert asyncio.run(_state(sessions, work)) == work


def _during_confirmation(monkeypatch, operation):
    confirm = mcp_erasure.confirm_or_abort

    def change_then_confirm(console, message, *, yes):
        with ThreadPoolExecutor(max_workers=1) as worker:
            worker.submit(asyncio.run, operation()).result(timeout=3)
        confirm(console, message, yes=yes)

    monkeypatch.setattr(mcp_erasure, "confirm_or_abort", change_then_confirm)


def test_acknowledge_rechecks_the_displayed_snapshot(operator, monkeypatch):
    sessions = operator
    work = asyncio.run(_seed(sessions))

    async def advance():
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=work, body=_PREVIEW)

    _during_confirmation(monkeypatch, advance)
    result = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (result.exit_code, result.stderr) == (
        1,
        "This request changed. Review it again before acknowledging it.\n",
    )
    assert result.stdout.startswith(_DISPLAY + "Waiting for preview.")
    assert asyncio.run(_state(sessions, work)).op == "erase"


@pytest.mark.parametrize(
    ("winner", "diagnostic", "final"),
    [
        ("erase", _MISSING, "missing"),
        ("acknowledge", _ALREADY_ACKNOWLEDGED, "acknowledged"),
    ],
)
def test_acknowledge_reports_the_winner_of_a_race(operator, monkeypatch, winner, diagnostic, final):
    sessions = operator
    work = asyncio.run(_seed(sessions, op="erase"))

    async def compete():
        async with sessions.begin() as session:
            if winner == "erase":
                assert await erasure_work.apply_answer(session, work=work, body=_ERASE)
            else:
                assert (
                    await erasure_work.acknowledge(session, work=work, local_user="other-operator")
                    == "recorded"
                )

    _during_confirmation(monkeypatch, compete)
    result = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (result.exit_code, result.stderr) == (1, diagnostic)
    assert "Recorded the acknowledgement" not in result.stdout
    assert asyncio.run(_state(sessions, work)) == final


@pytest.mark.parametrize(
    ("failure", "committed"),
    [
        ("write", False),
        ("before-commit", False),
        ("after-commit", True),
        ("close", True),
    ],
)
def test_acknowledge_never_claims_an_unconfirmed_commit(operator, monkeypatch, failure, committed):
    sessions = operator
    work = asyncio.run(_seed(sessions))

    class FailingSession(AsyncSession):
        attempted_commit = False

        async def scalar(self, statement, *args, **kwargs):
            if failure == "write" and getattr(statement, "is_update", False):
                raise RuntimeError(_SECRET)
            return await super().scalar(statement, *args, **kwargs)

        async def commit(self):
            self.attempted_commit = True
            if failure == "before-commit":
                raise RuntimeError(_SECRET)
            await super().commit()
            if failure == "after-commit":
                raise RuntimeError(_SECRET)

        async def __aexit__(self, *exc):
            await super().__aexit__(*exc)
            if failure == "close" and self.attempted_commit:
                raise RuntimeError(_SECRET)

    monkeypatch.setattr(
        mcp_erasure,
        "async_sessionmaker",
        lambda engine, **kwargs: async_sessionmaker(engine, class_=FailingSession, **kwargs),
    )
    result = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (result.exit_code, result.stderr) == (1, _UNCERTAIN)
    assert "Recorded the acknowledgement" not in result.stdout
    assert asyncio.run(_state(sessions, work)) == ("acknowledged" if committed else work)


def test_commands_need_no_provider_or_signing_access(operator, monkeypatch):
    sessions = operator
    work = asyncio.run(_seed(sessions))

    def unexpected(*_args, **_kwargs):
        pytest.fail("the commands only need the configured database")

    for name in (
        "daimon.adapters.cli.runtime.build_runtime",
        "daimon.core.mcp_identity.identity_signer",
        "httpx.AsyncClient.send",
    ):
        monkeypatch.setattr(name, unexpected)

    pending = _invoke(*_PENDING)
    assert (pending.exit_code, pending.stdout, pending.stderr) == (
        0,
        _DISPLAY + "Waiting for preview. The receiver is no longer registered.\n",
        "",
    )
    acknowledgement = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (acknowledgement.exit_code, acknowledgement.stderr) == (0, "")
    assert acknowledgement.stdout.endswith(
        'Recorded the acknowledgement for "records". Deletion at that receiver remains unconfirmed.\n'
    )
    assert asyncio.run(_state(sessions, work)) == "acknowledged"

    def bad_configuration():
        raise ValueError(_SECRET)

    monkeypatch.setattr(mcp_erasure, "load_settings", bad_configuration)
    failed = _invoke(*_ACKNOWLEDGE, _REQUEST, input="y\n")
    assert (failed.exit_code, failed.stdout, failed.stderr) == (1, "", _ACK_READ_FAILED)
