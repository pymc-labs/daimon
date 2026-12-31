"""The helper folder: who a token lets in, and which copy of a file wins."""

import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import HelperFolderFile
from daimon.core.stores import helper_asks, helper_folder
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow
from daimon.core.stores.helper_folder import FolderAccess, FolderFullError, LinkEndedError
from daimon.core.stores.turn_origins import create_origin, delete_origin, mark_serving_helpers
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import event, func, select
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime.now(UTC)
TOKEN = "folder-token"


async def _origin(session: AsyncSession, *, token: str | None = TOKEN) -> TurnOriginRow:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    origin = await create_origin(
        session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="slack",
        parent_channel_id="C1",
        thread_id="1.2",
        responder_ma_agent_id="agent_lead",
        responder_name="lead",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        expires_at=NOW + timedelta(minutes=10),
        now=NOW,
    )
    await mark_serving_helpers(session, origin_id=origin.id, folder_token=token)
    return origin


async def _helper_ask(session: AsyncSession, origin: TurnOriginRow) -> HelperAskRow:
    ask = await helper_asks.create_ask(
        session,
        tenant_id=origin.tenant_id,
        origin_id=origin.id,
        helper_agent_id="agent_a",
        helper_name="a",
        message="go",
        now=NOW,
    )
    await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=1)
    return ask.model_copy(update={"status": "running"})


async def _files(*pairs: tuple[str, bytes]) -> AsyncIterator[tuple[str, bytes]]:
    for pair in pairs:
        yield pair


async def _write(
    session: AsyncSession,
    access: FolderAccess,
    *pairs: tuple[str, bytes],
    keep_newer: bool = False,
) -> helper_folder.WriteReport:
    return await helper_folder.write_files(
        session, access=access, files=_files(*pairs), keep_newer=keep_newer, now=NOW
    )


async def _content(session: AsyncSession, access: FolderAccess) -> dict[str, bytes]:
    return {
        row.path: content
        async for row, content in helper_folder.stream_files(session, origin_id=access.origin_id)
    }


async def test_a_token_opens_a_folder_only_while_its_turn_and_for_a_helper_its_ask_is_live(
    db_session: AsyncSession,
) -> None:
    origin = await _origin(db_session)
    ask = await _helper_ask(db_session, origin)
    assert ask.files_token is not None
    main = await helper_folder.resolve_access(db_session, token=TOKEN, now=NOW)
    helper = await helper_folder.resolve_access(db_session, token=ask.files_token, now=NOW)
    assert main == FolderAccess(origin.id, origin.tenant_id)
    assert helper == FolderAccess(origin.id, origin.tenant_id, ask.id), (
        "a helper's writes are its own"
    )
    assert await helper_folder.resolve_access(db_session, token="guess", now=NOW) is None

    later = NOW + timedelta(minutes=11)
    assert await helper_folder.resolve_access(db_session, token=TOKEN, now=later) is None
    assert await helper_folder.resolve_access(db_session, token=ask.files_token, now=later) is None

    await helper_asks.stop_open_asks(db_session, origin_id=origin.id, now=NOW)
    assert await helper_folder.resolve_access(db_session, token=ask.files_token, now=NOW) is None
    assert await helper_folder.resolve_access(db_session, token=TOKEN, now=NOW) == main


async def test_a_turn_the_previous_release_serves_has_no_folder(db_session: AsyncSession) -> None:
    origin = await _origin(db_session, token=None)
    ask = await _helper_ask(db_session, origin)
    assert ask.files_token is not None
    assert await helper_folder.resolve_access(db_session, token=ask.files_token, now=NOW) is None


async def test_a_write_waits_for_nothing_but_checks_the_link_again_once_it_has_the_folder(
    db_session: AsyncSession,
) -> None:
    origin = await _origin(db_session)
    ask = await _helper_ask(db_session, origin)
    access = FolderAccess(origin.id, origin.tenant_id, ask.id)
    await helper_asks.stop_open_asks(db_session, origin_id=origin.id, now=NOW)

    with pytest.raises(LinkEndedError):
        await _write(db_session, access, ("late.txt", b"x"))
    assert await helper_folder.list_files(db_session, origin_id=origin.id) == []


async def test_an_archive_never_puts_an_old_version_back(db_session: AsyncSession) -> None:
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    await _write(db_session, access, ("a.txt", b"one"), ("b.txt", b"b"))
    await _write(db_session, access, ("a.txt", b"two"))

    stale = await _write(db_session, access, ("a.txt", b"one"), ("b.txt", b"b"), keep_newer=True)

    assert (stale.saved, stale.kept_newer) == ([], ["a.txt"]), "b.txt equals the current one"
    assert (await _content(db_session, access))["a.txt"] == b"two"

    edited = await _write(db_session, access, ("a.txt", b"three"), keep_newer=True)
    assert edited.saved == ["a.txt"], "a new version is not an old one"
    one_file = await _write(db_session, access, ("a.txt", b"one"))
    assert one_file.saved == ["a.txt"], "a single file always writes"
    assert (await _content(db_session, access))["a.txt"] == b"one"


@pytest.mark.parametrize("keep_newer", [True, False], ids=["archive", "one file"])
async def test_a_path_that_comes_twice_is_one_file_and_its_last_version_wins(
    db_session: AsyncSession, keep_newer: bool
) -> None:
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    twice = [("a.txt", b"one"), ("a.txt", b"two"), ("a.txt", b"one"), ("b.txt", b"b")]

    report = await _write(db_session, access, *twice, keep_newer=keep_newer)

    assert report == helper_folder.WriteReport(saved=["a.txt", "b.txt"])
    assert await _content(db_session, access) == {"a.txt": b"one", "b.txt": b"b"}


async def test_a_deleted_file_stays_deleted_until_a_new_version_comes(
    db_session: AsyncSession,
) -> None:
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    await _write(db_session, access, ("a.txt", b"one"), ("b.txt", b"b"))
    await _write(db_session, access, ("a.txt", b"two"))

    assert await helper_folder.delete_file(db_session, access=access, path="a.txt", now=NOW)
    again = await helper_folder.delete_file(db_session, access=access, path="a.txt", now=NOW)
    assert not again, "a file that is not there is no error"
    assert await _content(db_session, access) == {"b.txt": b"b"}
    assert await helper_folder.read_file(db_session, origin_id=origin.id, path="a.txt") is None
    assert [
        row.path for row in await helper_folder.list_files(db_session, origin_id=origin.id)
    ] == ["b.txt"]

    for old in (b"one", b"two"):
        report = await _write(db_session, access, ("a.txt", old), ("b.txt", b"b"), keep_newer=True)
        assert report == helper_folder.WriteReport(stay_deleted=["a.txt"]), old
    assert await _content(db_session, access) == {"b.txt": b"b"}

    edited = await _write(db_session, access, ("a.txt", b"three"), keep_newer=True)
    assert edited.saved == ["a.txt"], "a changed file is a new one"
    await helper_folder.delete_file(db_session, access=access, path="a.txt", now=NOW)
    sent = await _write(db_session, access, ("a.txt", b"three"))
    assert sent.saved == ["a.txt"], "sent on its own, the same file is wanted back"
    assert await _content(db_session, access) == {"a.txt": b"three", "b.txt": b"b"}


async def test_a_deleted_file_leaves_its_room_and_its_name(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_BYTES", 10)
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 1)
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    await _write(db_session, access, ("a", b"1234567890"))
    await helper_folder.delete_file(db_session, access=access, path="a", now=NOW)

    report = await _write(db_session, access, ("a/b", b"0987654321"))

    assert report.saved == ["a/b"], "neither its bytes, its place nor its name counts any more"


async def test_a_stopped_helper_deletes_nothing(db_session: AsyncSession) -> None:
    origin = await _origin(db_session)
    ask = await _helper_ask(db_session, origin)
    await _write(db_session, FolderAccess(origin.id, origin.tenant_id), ("a", b"x"))
    await helper_asks.stop_open_asks(db_session, origin_id=origin.id, now=NOW)

    with pytest.raises(LinkEndedError):
        await helper_folder.delete_file(
            db_session,
            access=FolderAccess(origin.id, origin.tenant_id, ask.id),
            path="a",
            now=NOW,
        )


async def test_every_version_says_whose_it_is(db_session: AsyncSession) -> None:
    origin = await _origin(db_session)
    ask = await _helper_ask(db_session, origin)
    await _write(db_session, FolderAccess(origin.id, origin.tenant_id), ("m.txt", b"main"))
    await _write(db_session, FolderAccess(origin.id, origin.tenant_id, ask.id), ("h.txt", b"help"))

    rows = {r.path: r for r in await helper_folder.list_files(db_session, origin_id=origin.id)}

    assert rows["m.txt"].ask_id is None and rows["h.txt"].ask_id == ask.id
    assert rows["h.txt"].sha256 == hashlib.sha256(b"help").hexdigest() and rows["h.txt"].size == 4


async def test_a_file_and_a_folder_cannot_share_a_name(db_session: AsyncSession) -> None:
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    await _write(db_session, access, ("a", b"file"), ("d/x", b"x"))

    report = await _write(db_session, access, ("a/b", b"no"), ("d", b"no"), ("d/y", b"y"))

    assert report.blocked == ["a/b", "d"] and report.saved == ["d/y"]


async def test_a_write_past_the_folders_limits_saves_nothing(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_BYTES", 10)
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 2)
    origin = await _origin(db_session)
    access = FolderAccess(origin.id, origin.tenant_id)
    await _write(db_session, access, ("a", b"12345"))

    for pairs in ((("b", b"1"), ("c", b"1")), (("b", b"123456"),)):
        with pytest.raises(FolderFullError):
            async with db_session.begin_nested():
                await _write(db_session, access, *pairs)
        assert set(await _content(db_session, access)) == {"a"}, "the first of them was undone"
    async with db_session.begin_nested():
        await _write(db_session, access, ("a", b"1234567890"))
    assert (await _content(db_session, access))["a"] == b"1234567890", "a rewrite counts once"


async def test_the_folder_goes_with_its_turn(db_session: AsyncSession) -> None:
    origin = await _origin(db_session)
    await _write(db_session, FolderAccess(origin.id, origin.tenant_id), ("a", b"x"))

    await delete_origin(db_session, origin_id=origin.id)

    left = await db_session.scalar(select(func.count()).select_from(HelperFolderFile))
    assert left == 0


async def test_listing_the_folder_never_reads_the_bytes_of_its_files(
    db_session: AsyncSession,
) -> None:
    origin = await _origin(db_session)
    await _write(db_session, FolderAccess(origin.id, origin.tenant_id), ("a.txt", b"abc"))
    sent: list[str] = []
    bind = db_session.sync_session.get_bind()

    def record(_conn: object, _cur: object, statement: str, *_rest: object) -> None:
        sent.append(statement)

    event.listen(bind, "before_cursor_execute", record)
    try:
        [file] = await helper_folder.list_files(db_session, origin_id=origin.id)
    finally:
        event.remove(bind, "before_cursor_execute", record)

    assert (file.path, file.size) == ("a.txt", 3)
    assert sent and all("helper_folder_files.content" not in sql for sql in sent)
