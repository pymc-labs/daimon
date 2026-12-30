"""`/helper-folder/{token}`: one turn's shared folder, moved whole or one file at a time."""

import asyncio
import io
import os
import shutil
import socket
import subprocess
import tarfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import uvicorn
from daimon.adapters.mcp.helper_folder_route import build_helper_folder_route
from daimon.core.helper_folder import folder_commands
from daimon.core.stores import helper_asks, helper_folder
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from daimon.core.stores.turn_origins import create_origin, mark_serving_helpers
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

TOKEN = "main-token"


async def _turn(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> tuple[TurnOriginRow, HelperAskRow]:
    """A live turn that shares a folder, and one helper ask running in it."""
    now = datetime.now(UTC)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        origin = await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C1",
            thread_id="1.2",
            responder_ma_agent_id="ag_lead",
            responder_name="lead",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            expires_at=now + timedelta(minutes=10),
            now=now,
        )
        await mark_serving_helpers(session, origin_id=origin.id, folder_token=TOKEN)
        ask = await helper_asks.create_ask(
            session,
            tenant_id=tenant.id,
            origin_id=origin.id,
            helper_agent_id="ag_argon",
            helper_name="argon",
            message="look",
            now=now,
        )
        await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=1)
    return origin, ask


def _app(sessionmaker: async_sessionmaker[AsyncSession]) -> Starlette:
    route = build_helper_folder_route(sessionmaker)
    return Starlette(
        routes=[
            Route("/helper-folder/{token}", route, methods=["GET", "PUT", "DELETE"]),
            Route("/helper-folder/{token}/{path:path}", route, methods=["GET", "PUT", "DELETE"]),
        ]
    )


def _client(sessionmaker: async_sessionmaker[AsyncSession]) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=_app(sessionmaker))
    return httpx.AsyncClient(transport=transport, base_url="http://t")


def _tar(files: dict[str, bytes]) -> bytes:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        for name, body in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return out.getvalue()


def _untar(data: bytes) -> dict[str, bytes]:
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        return {m.name: (f.read() if (f := tar.extractfile(m)) else b"") for m in tar if m.isfile()}


async def test_an_empty_folder_is_a_valid_empty_archive_and_files_go_in_and_out(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    await _turn(committing_sessionmaker)
    async with _client(committing_sessionmaker) as client:
        empty = await client.get(f"/helper-folder/{TOKEN}")
        archive = _tar({"./a.txt": b"A", "d/b.txt": b"B"})
        sent = await client.put(f"/helper-folder/{TOKEN}", content=archive)
        whole = await client.get(f"/helper-folder/{TOKEN}")
        one = await client.get(f"/helper-folder/{TOKEN}/d/b.txt")
        missing = await client.get(f"/helper-folder/{TOKEN}/nope.txt")

    assert empty.status_code == 200 and _untar(empty.content) == {}
    assert (sent.status_code, sent.text) == (200, "Saved 2 files.\n")
    assert _untar(whole.content) == {"a.txt": b"A", "d/b.txt": b"B"}
    assert one.content == b"B" and one.headers["content-security-policy"] == "sandbox"
    assert one.headers["content-disposition"].startswith("attachment;")
    assert missing.status_code == 404


async def test_two_spellings_of_a_path_in_one_archive_are_one_file(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    await _turn(committing_sessionmaker)
    async with _client(committing_sessionmaker) as client:
        archive = _tar({"a.txt": b"first", "./a.txt": b"last"})
        sent = await client.put(f"/helper-folder/{TOKEN}", content=archive)
        whole = await client.get(f"/helper-folder/{TOKEN}")

    assert (sent.status_code, sent.text) == (200, "Saved 1 file.\n")
    assert _untar(whole.content) == {"a.txt": b"last"}


async def test_a_helper_writes_in_its_own_name_only_while_it_runs(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    origin, ask = await _turn(committing_sessionmaker)
    mine = f"/helper-folder/{ask.files_token}"
    async with _client(committing_sessionmaker) as client:
        saved = await client.put(f"{mine}/notes/x.md", content=b"x")
        seen = await client.get(f"/helper-folder/{TOKEN}/notes/x.md")
        async with committing_sessionmaker.begin() as session:
            await helper_asks.stop_open_asks(session, origin_id=origin.id, now=datetime.now(UTC))
        late_write = await client.put(f"{mine}/late.md", content=b"x")
        late_read = await client.get(f"{mine}/notes/x.md")
        main_still = await client.get(f"/helper-folder/{TOKEN}/notes/x.md")

    async with committing_sessionmaker() as session:
        [row] = await helper_folder.list_files(session, origin_id=origin.id)
    assert saved.status_code == 201 and seen.content == b"x"
    assert row.ask_id == ask.id, "the write says which helper made it"
    assert (late_write.status_code, late_read.status_code) == (404, 404), "a stopped helper is out"
    assert main_still.status_code == 200, "the asking agent is not"


async def test_no_token_no_folder_and_no_body_is_read_for_it(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    await _turn(committing_sessionmaker)
    pulled = 0

    async def body() -> AsyncIterator[bytes]:
        nonlocal pulled
        pulled += 1
        yield b"x"

    async with _client(committing_sessionmaker) as client:
        unknown = [
            await client.get("/helper-folder/guess"),
            await client.put("/helper-folder/guess", content=body()),
            await client.put("/helper-folder/guess/a.txt", content=body()),
        ]

    assert [r.status_code for r in unknown] == [404, 404, 404] and pulled == 0


async def test_an_old_copy_in_an_archive_does_not_replace_a_newer_file(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    await _turn(committing_sessionmaker)
    old = _tar({"a.txt": b"one", "b.txt": b"b"})
    async with _client(committing_sessionmaker) as client:
        await client.put(f"/helper-folder/{TOKEN}", content=old)
        await client.put(f"/helper-folder/{TOKEN}/a.txt", content=b"two")
        again = await client.put(f"/helper-folder/{TOKEN}", content=old)
        got = await client.get(f"/helper-folder/{TOKEN}/a.txt")

    assert got.content == b"two"
    assert again.text == "Nothing new to save.\nKept the newer version of a.txt.\n"


async def test_what_the_folder_may_not_take_is_refused_in_plain_words_and_saves_nothing(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, _ = await _turn(committing_sessionmaker)
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 2)
    link = tarfile.TarInfo("ln")
    link.type, link.linkname = tarfile.SYMTYPE, "/etc/passwd"
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        tar.addfile(link)
        for name in ("../up.txt", "ok.txt"):
            info = tarfile.TarInfo(name)
            info.size = 1
            tar.addfile(info, io.BytesIO(b"x"))
    async with _client(committing_sessionmaker) as client:
        notes = await client.put(f"/helper-folder/{TOKEN}", content=out.getvalue())
        crowded = await client.put(
            f"/helper-folder/{TOKEN}", content=_tar({"a": b"1", "b": b"2", "c": b"3"})
        )
        garbage = await client.put(f"/helper-folder/{TOKEN}", content=b"not an archive")
        escape = await client.put(f"/helper-folder/{TOKEN}/a//x", content=b"x")
        huge = await client.put(
            f"/helper-folder/{TOKEN}/big",
            content=b"x",
            headers={"content-length": str(MAX_UPLOAD_BYTES + 1)},
        )

    assert notes.text == (
        "Saved 1 file.\nLeft out ln (it is a link), ../up.txt (its path is not allowed).\n"
    )
    assert crowded.status_code == 413 and crowded.text.startswith("Nothing was saved")
    assert "delete_file" in crowded.text, "it says how to make room"
    assert garbage.status_code == 400 and "Nothing was saved." in garbage.text
    assert escape.status_code == 400 and huge.status_code == 413
    async with committing_sessionmaker() as session:
        names = [f.path for f in await helper_folder.list_files(session, origin_id=origin.id)]
    assert names == ["ok.txt"], "the refused uploads left nothing behind"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.skipif(shutil.which("curl") is None or shutil.which("tar") is None, reason="no curl")
async def test_the_commands_the_helpers_are_given_work_with_real_tar_and_curl(
    committing_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    await _turn(committing_sessionmaker)
    port = _free_port()
    config = uvicorn.Config(
        _app(committing_sessionmaker), host="127.0.0.1", port=port, log_level="error"
    )
    server = uvicorn.Server(config)
    serving = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0)  # sleep-ok: yields until the local server is listening
    base = f"http://127.0.0.1:{port}/helper-folder/{TOKEN}"
    pull, push, push_file, delete_file = folder_commands(base)
    (tmp_path / "shared" / "sub").mkdir(parents=True)
    (tmp_path / "shared" / "hello.txt").write_text("hi")
    (tmp_path / "shared" / "sub" / "deep.txt").write_text("deep")
    (tmp_path / "one.txt").write_text("one")

    async def sh(command: str, cwd: Path) -> str:
        proc = await asyncio.create_subprocess_shell(
            command,
            cwd=cwd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={**os.environ, "COPYFILE_DISABLE": "1"},  # macOS tar adds ._ files
        )
        out, err = await proc.communicate()
        assert proc.returncode == 0, err.decode()
        return out.decode()

    try:
        first = await sh(push, tmp_path)
        single = await sh(
            push_file.replace("<file>", "one.txt").replace("<path>", "dir/one.txt"), tmp_path
        )
        (tmp_path / "huge.bin").write_bytes(b"x" * (MAX_UPLOAD_BYTES + 1))
        refused = await sh(
            push_file.replace("<file>", "huge.bin").replace("<path>", "huge.bin"), tmp_path
        )
        other = tmp_path / "other"
        other.mkdir()
        await sh(pull, other)
        deleted = await sh(delete_file.replace("<path>", "hello.txt"), other)
        again = await sh(delete_file.replace("<path>", "hello.txt"), other)
        old_copy = await sh(push, other)
    finally:
        server.should_exit = True
        await serving

    assert first == "Saved 2 files.\n" and single == "Saved dir/one.txt.\n"
    assert refused == "A file may be at most 24 MB.\n", "a refused upload shows its words"
    assert (other / "shared" / "sub" / "deep.txt").read_text() == "deep"
    assert (other / "shared" / "dir" / "one.txt").read_text() == "one"
    assert deleted == "Deleted hello.txt.\n" and again == "There is no hello.txt in the folder.\n"
    assert old_copy == ("Nothing new to save.\nLeft out, because it was deleted: hello.txt.\n"), (
        "the copy pulled before it was deleted does not bring it back"
    )
