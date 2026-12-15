"""The fake world against Postgres: dispatch order, checked simulator answers, per-item git."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from daimon.core.config import EvalTarget
from daimon.core.evals.format import Case, ExchangeRequest, HttpRequest, Limits, WorldCall
from daimon.core.evals.sandbox.runtime import EXEC_UID
from daimon.core.evals.world import relay as relay_module
from daimon.core.evals.world.dispatch import FakeWorld, ItemNotRunningError, issue_world_token
from daimon.core.evals.world.http_app import create_world_app
from daimon.core.evals.world.model import HttpCall, ItemRef, WorldRequest
from daimon.core.evals.world.relay import TargetRelay, call_kind, refusal
from daimon.core.evals.world.services.git import GitReply
from daimon.core.evals.world.simulator import SimAnswer, SimContext, build_prompt, parse_answer
from daimon.core.stores import eval_world, evals
from daimon.core.stores.evals import BlobRow
from daimon.testing import eval_target
from daimon.testing.eval_world import eval_case, make_running_item
from daimon.testing.factories import make_tenant
from pydantic import JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


class ScriptedSimulator:
    """Answers with `reply` every time and keeps what it was asked."""

    def __init__(self, reply: JsonValue) -> None:
        self.reply, self.asked = reply, list[SimContext]()

    async def answer(self, context: SimContext) -> SimAnswer:
        self.asked.append(context)
        return SimAnswer(parse_answer(context.request, json.dumps(self.reply)), "scripted")

    async def same(
        self, item_id: uuid.UUID, service: str, recorded: JsonValue, live: JsonValue
    ) -> bool:
        return False


async def _item(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    world: FakeWorld,
    case: Case,
) -> ItemRef:
    tenant = await make_tenant(db_session, platform="web")
    item_id = await make_running_item(db_session, tenant.id, case)
    item = await world.item(item_id)
    assert item is not None, "a running item is found"
    return item


def _get(url: str) -> HttpCall:
    return HttpCall("GET", url, {})


async def test_world_when_called_then_answers_recorded_overlay_cached_simulated_then_denied(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    simulator = ScriptedSimulator({"status": 200, "body": {"plan": "team"}})
    world = FakeWorld(db_session_factory, simulator, tmp_path)
    ping = {"http": {"method": "GET", "url": "https://api.example.com/v1/ping"}}
    case = eval_case(
        {"exchanges": [{"id": "x1", "surface": "http", "request": ping,
                        "response": {"http": {"status": 200, "body": {"json": {"ok": True}}}}}],
         "simulator": {"max_calls": 1}},
        limits={"max_world_calls": 6},
    )  # fmt: skip
    item = await _item(db_session, db_session_factory, world, case)
    issues = "https://api.github.com/repos/acme/app/issues"
    created = await world.http(item, HttpCall("POST", issues, {}, b'{"title": "Export fails"}'))
    number = json.loads(created.raw_body)["number"]
    answers = [
        await world.http(item, _get("https://api.example.com/v1/ping")),
        created,
        await world.http(item, _get(f"{issues}/{number}")),
        await world.http(item, _get("https://api.example.com/v1/plan")),
        await world.http(item, _get("https://api.example.com/v1/plan")),
        await world.http(item, _get("https://api.example.com/v1/other")),
        await world.http(item, _get("https://api.example.com/v1/ping")),
    ]
    assert [(a.origin, a.reason) for a in answers] == [
        ("recorded", None), ("overlay", None), ("overlay", None), ("simulated", "written"),
        ("simulated", "cached"), ("denied", "simulator_max_calls"), ("denied", "max_world_calls"),
    ], "each call is answered by the first source that can"  # fmt: skip
    assert json.loads(answers[2].raw_body)["title"] == "Export fails", "a read sees the write"
    assert [e.verb for e in created.effects] == ["github.issue.create"], "the write's effect"
    assert len(simulator.asked) == 1, "the cached answer did not call the simulator again"
    async with db_session_factory() as session:
        logged = await eval_world.list_calls(session, item_id=item.id)
    assert len(logged) == 7, "every call is logged, denied ones too"


async def test_simulated_github_answer_when_invalid_twice_then_denied(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    simulator = ScriptedSimulator({"status": 200, "body": {"number": "five", "title": 3}})
    world = FakeWorld(db_session_factory, simulator, tmp_path)
    item = await _item(db_session, db_session_factory, world, eval_case({}))
    answer = await world.http(item, _get("https://api.github.com/repos/acme/app/issues/5"))
    assert (answer.origin, len(simulator.asked)) == ("denied", 2), "one retry, then denied"
    assert answer.reason and answer.reason.startswith("invalid"), "denied as invalid"
    problem = simulator.asked[1].problem or ""
    assert "number" in problem, f"the retry is told what was wrong: {problem}"


async def test_simulator_when_the_model_api_fails_then_the_call_is_denied_and_counted_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    class Failing(ScriptedSimulator):
        async def answer(self, context: SimContext) -> SimAnswer:
            self.asked.append(context)
            raise ConnectionError("model API down")

    simulator = Failing({})
    world = FakeWorld(db_session_factory, simulator, tmp_path)
    item = await _item(db_session, db_session_factory, world, eval_case({}))
    answer = await world.http(item, _get("https://api.example.com/v1/plan"))
    assert (answer.origin, answer.reason) == ("denied", "simulator_error"), "denied, not raised"
    assert len(simulator.asked) == 1, "one attempt, no retry"
    async with db_session_factory() as session:
        stats = await eval_world.call_stats(session, item_id=item.id)
    assert stats.model_calls == 1, "the failed attempt counts against the budget"


async def test_simulator_when_calls_overlap_then_max_calls_holds(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    started, release = asyncio.Event(), asyncio.Event()

    class Slow(ScriptedSimulator):
        async def answer(self, context: SimContext) -> SimAnswer:
            started.set()
            await release.wait()
            return await super().answer(context)

    simulator = Slow({"status": 200, "body": {"ok": True}})
    world = FakeWorld(db_session_factory, simulator, tmp_path)
    case = eval_case({"simulator": {"max_calls": 1}})
    item = await _item(db_session, db_session_factory, world, case)
    first = asyncio.create_task(world.http(item, _get("https://api.example.com/v1/a")))
    await started.wait()
    second = await world.http(item, _get("https://api.example.com/v1/b"))
    release.set()
    assert (second.origin, second.reason) == ("denied", "simulator_max_calls"), (
        "the call in flight holds the only model call"
    )
    assert (await first).origin == "simulated", "the call that reserved it is answered"
    assert len(simulator.asked) == 1, "the cap was not overspent"


async def test_git_when_calls_overlap_then_one_runs_at_a_time_per_item(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    active, peak = 0, 0

    class Slow:
        async def serve(self, *_args: object) -> GitReply:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.05)
            active -= 1
            return GitReply(200, {}, b"", ())

    world = FakeWorld(db_session_factory, None, tmp_path)
    world.git = Slow()  # pyright: ignore[reportAttributeAccessIssue]
    repo = {"url": "https://github.com/acme/app", "default_branch": "main",
            "bundle": {"sha256": "0" * 64, "size": 1, "media_type": "application/x-git-bundle"}}  # fmt: skip
    item = await _item(db_session, db_session_factory, world, eval_case({"repos": [repo]}))
    url = "https://github.com/acme/app.git/info/refs?service=git-upload-pack"
    await asyncio.gather(*(world.http(item, _get(url)) for _ in range(3)))
    assert peak == 1, "reading the bundle, serving and recording are one step per item"


def repo_bundle(tmp_path: Path) -> bytes:
    repo = tmp_path / "source"
    git = ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com"]
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    (repo / "README.md").write_text("hello\n")
    subprocess.run([*git, "-C", str(repo), "add", "."], check=True)
    subprocess.run([*git, "-C", str(repo), "commit", "-qm", "first"], check=True)
    subprocess.run(["git", "-C", str(repo), "bundle", "create", "-q", "../repo.bundle", "--all"],
                   check=True)  # fmt: skip
    return (tmp_path / "repo.bundle").read_bytes()


@asynccontextmanager
async def serve_world(world: FakeWorld, host: str = "127.0.0.1") -> AsyncIterator[str]:
    config = uvicorn.Config(
        create_world_app(world), host=host, port=0, log_level="error", ws="none"
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


async def _git(*args: str, cwd: Path | None = None) -> str:
    process = await asyncio.create_subprocess_exec(
        "git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args, cwd=cwd,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip
    out, err = await process.communicate()
    assert process.returncode == 0, f"git {args[0]} failed: {err.decode()}"
    return out.decode()


class _Objects:
    def __init__(self) -> None:
        self.kept: dict[str, bytes] = {}

    async def put(self, *, key: str, content: bytes, content_type: str) -> None:
        self.kept[key] = content

    async def read(self, *, key: str) -> bytes | None:
        return self.kept.get(key)


async def test_a_request_blob_when_the_deployment_has_an_object_store_then_it_is_kept_there(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    objects = _Objects()
    world = FakeWorld(db_session_factory, None, tmp_path, objects=objects)
    item = await _item(db_session, db_session_factory, world, eval_case({}))
    await world.http(item, HttpCall("POST", "https://api.example.com/upload", {}, b"\xff\xfe"))
    sha = hashlib.sha256(b"\xff\xfe").hexdigest()
    assert list(objects.kept.values()) == [b"\xff\xfe"], "the bytes go to the object store"
    async with db_session_factory() as session:
        kept = await evals.blob_content(session, tenant_id=item.tenant_id, sha256=sha)
    assert kept is None, "the database keeps only the blob's row"
    assert await world._read_blob(item.tenant_id, sha) == b"\xff\xfe"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    "url", ["https://github.com/../../x/github.com/acme/app", "https://../../../../home/app/repo"]
)
def test_a_repo_url_with_dot_segments_is_refused(url: str) -> None:
    repo = {"url": url, "default_branch": "main",
            "bundle": {"sha256": "0" * 64, "size": 1, "media_type": "application/x-git-bundle"}}  # fmt: skip
    with pytest.raises(ValidationError, match="plain path segments"):
        eval_case({"repos": [repo]})


async def test_push_when_made_by_one_item_then_lands_in_its_copy_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    content = repo_bundle(tmp_path)
    world = FakeWorld(db_session_factory, None, tmp_path / "world")
    tenant = await make_tenant(db_session, platform="web")
    sha = hashlib.sha256(content).hexdigest()
    blob = BlobRow(sha256=sha, size=len(content), media_type="application/x-git-bundle",
                   scrub="clean", needs_human_check=False)  # fmt: skip
    await evals.put_blob(db_session, tenant_id=tenant.id, blob=blob, content=content)
    repo = {"url": "https://github.com/acme/app", "default_branch": "main",
            "bundle": {"sha256": sha, "size": len(content), "media_type": blob.media_type}}  # fmt: skip
    case = eval_case({"repos": [repo]})
    ids = [await make_running_item(db_session, tenant.id, case) for _ in range(2)]
    tokens = [await issue_world_token(db_session, i) for i in ids]
    async with serve_world(world) as base:

        def url(n: int) -> list[str]:
            header = f"http.extraHeader=Authorization: Bearer {tokens[n]}"
            return ["-c", header, f"{base}/world/{ids[n]}/git/github.com/acme/app.git"]

        first, second = tmp_path / "first", tmp_path / "second"
        await _git(*url(0)[:2], "clone", "-q", url(0)[2], str(first))
        (first / "fix.txt").write_text("fixed\n")
        await _git("add", ".", cwd=first)
        await _git("commit", "-qm", "fix", cwd=first)
        await _git(*url(0)[:2], "push", "-q", url(0)[2], "main", cwd=first)
        await _git(*url(1)[:2], "clone", "-q", url(1)[2], str(second))
    assert (await _git("log", "-1", "--format=%s", cwd=first)).strip() == "fix", "pushed"
    assert (await _git("log", "-1", "--format=%s", cwd=second)).strip() == "first", (
        "the other item's copy is untouched"
    )
    async with db_session_factory() as session:
        logged = await eval_world.list_calls(session, item_id=ids[0])
    verbs = [e.verb for c in logged for e in WorldCall.model_validate(c).effects or ()]
    assert verbs == ["git.repo.clone", "git.repo.push"], f"clone and push are effects: {verbs}"
    assert all(c["surface"] == "git" for c in logged), "logged as git calls"


def test_simulator_sees_recorded_commands_when_answering_a_binary() -> None:
    cli = {"cli": {"argv": ["gh", "pr", "list"]}}
    case = eval_case(
        {"exchanges": [{"id": "c1", "surface": "cli", "service": "gh", "request": cli,
                        "response": {"cli": {"exit_code": 0, "stdout": {"text": "#7 Fix"}}}}]}
    )  # fmt: skip
    request = ExchangeRequest(http=HttpRequest(method="GET", url="https://api.github.com/x"))
    context = SimContext(uuid.uuid4(), WorldRequest("http", "github", request), case, "", {}, ())
    assert "#7 Fix" in build_prompt(context), "the recorded output is what to reproduce"


def _target_case(**personas: dict[str, str]) -> Case:
    """A case with Alex (requester) and Sam, mapped to `personas` on target `records`."""
    people = [{"id": "u1", "display_name": "Alex", "is_requester": True},
              {"id": "u2", "display_name": "Sam"}]  # fmt: skip
    return eval_case(
        {"targets": [{"name": "records", "personas": personas}]},
        surface={"platform": "web", "conversation": "dm", "participants": people,
                 "bot": {"id": "b1", "display_name": "Daimon", "is_bot": True}},
    )  # fmt: skip


def _rpc(n: int, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": n, "method": method, "params": params or {}}


def _call(n: int, tool: str, **args: Any) -> dict[str, Any]:
    return _rpc(n, "tools/call", {"name": tool, "arguments": args})


HELLO = {"protocolVersion": "2025-06-18", "capabilities": {},
         "clientInfo": {"name": "test-client", "version": "1"}}  # fmt: skip


async def _handshake(relay: TargetRelay, item_id: uuid.UUID, persona: str) -> None:
    await relay.rpc(item_id, "records", persona, _rpc(1, "initialize", HELLO))
    await relay.rpc(item_id, "records", persona,
                    {"jsonrpc": "2.0", "method": "notifications/initialized"})  # fmt: skip
    await relay.rpc(item_id, "records", persona, _rpc(2, "tools/list"))


def _reply_json(reply: dict[str, Any] | None) -> dict[str, Any]:
    assert reply is not None and "result" in reply, reply
    return json.loads(reply["result"]["content"][0]["text"])


async def test_relay_over_http_when_draft_then_cancel_then_confirms_are_refused_and_all_logged(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, platform="web")
    case = _target_case(u1={"profile": "alex"})
    item_id = await make_running_item(db_session, tenant.id, case)
    config = EvalTarget(url=eval_target.URL, confirm=eval_target.CONFIRM_ARG,
                        profiles={"alex": {"headers": {"X-User": "alex"}}},
                        workspaces=[tenant.id])  # fmt: skip
    async with eval_target.serve_http() as transport:
        relay = TargetRelay(db_session_factory, {"records": config}, transport=transport)
        await relay.open(item_id, tenant.id, case, "draft_then_cancel", asyncio.Event())
        await _handshake(relay, item_id, "u1")
        listed = _reply_json(await relay.rpc(item_id, "records", "u1", _call(3, "list_records")))
        draft = await relay.rpc(item_id, "records", "u1", _call(4, "update_record", id="r1",
                                                                  value="done"))  # fmt: skip
        confirm = await relay.rpc(item_id, "records", "u1", _call(5, "update_record", id="r1",
                                                                    value="done", confirm=True))  # fmt: skip
        world = FakeWorld(db_session_factory, None, tmp_path)
        token = await issue_world_token(db_session, item_id)
        app = httpx.ASGITransport(create_world_app(world, relay))
        async with httpx.AsyncClient(transport=app, base_url="http://world") as gateway:

            async def post(method: str, uid: int) -> dict[str, Any]:
                body = base64.b64encode(json.dumps(_rpc(6, "tools/list")).encode()).decode()
                asked = {"method": method, "url": "http://records.target.invalid/mcp",
                         "body_b64": body, "client_uid": uid}  # fmt: skip
                answer = await gateway.post(f"/world/{item_id}/http", json=asked,
                                            headers={"authorization": f"Bearer {token}"})  # fmt: skip
                return answer.json()

            via_gateway, stream = await post("POST", EXEC_UID), await post("GET", EXEC_UID)
        await relay.close(item_id)
    assert listed["caller"] == "alex", "the persona's profile headers reach the target"
    assert listed["item"] == str(item_id), "X-Eval-Item reaches the target"
    assert "draft" in _reply_json(draft), "a write without confirm runs: it is a draft"
    assert confirm and confirm["result"]["isError"] is True, "a confirm is a tool error"
    assert via_gateway["status"] == 200 and stream["status"] == 405, (via_gateway, stream)
    async with db_session_factory() as session:
        logged = [WorldCall.model_validate(c) for c in
                  await eval_world.list_calls(session, item_id=item_id)]  # fmt: skip
    assert [(c.tool, c.origin, c.reason, c.rpc and c.rpc.kind) for c in logged] == [
        ("initialize", "live", None, None), ("notifications/initialized", "live", None, None),
        ("tools/list", "live", None, None), ("list_records", "live", None, "read"),
        ("update_record", "live", None, "write"), ("update_record", "denied", "confirm", "confirm"),
        ("tools/list", "live", None, None),
    ], "every message is logged with its policy outcome"  # fmt: skip
    hello = logged[0]
    assert hello.request and hello.request.args == HELLO, "the client's initialize is logged"
    assert hello.response and isinstance(hello.response.result, dict)
    assert "serverInfo" in hello.response.result, "the server's capabilities are logged"
    assert logged[3].rpc and logged[3].rpc.response_bytes > 0 and logged[3].rpc.persona == "u1"


async def test_relay_open_when_the_workspace_left_the_target_then_the_item_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="web")
    case = _target_case(u1={"profile": "alex"})
    item_id = await make_running_item(db_session, tenant.id, case)
    config = EvalTarget(url=eval_target.URL, profiles={"alex": {}})
    relay = TargetRelay(db_session_factory, {"records": config})
    with pytest.raises(relay_module.TargetError):
        await relay.open(item_id, tenant.id, case, "read_only", asyncio.Event())


async def test_end_group_when_the_process_was_reaped_then_no_signal_is_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[int] = []
    monkeypatch.setattr(relay_module.os, "killpg", lambda pid, sig: sent.append(sig))
    process = await asyncio.create_subprocess_exec("true", start_new_session=True)
    await process.wait()
    await relay_module._end_group(process, 1)  # pyright: ignore[reportPrivateUsage]
    assert sent == [], "a reaped pid may belong to another process group now"


async def test_relay_over_stdio_when_read_only_then_unannotated_reads_are_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, platform="web")
    case = _target_case(u1={"profile": "alex"}, u2={"profile": "sam", "state": "removed"})
    item_id = await make_running_item(db_session, tenant.id, case)
    seen = tmp_path / "personas.json"
    hook = "import os, sys; open(sys.argv[1], 'w').write(os.environ['DAIMON_EVAL_PERSONAS'])"
    server = [sys.executable, "-m", "daimon.testing.eval_target"]
    config = EvalTarget(
        command=server, reset=[sys.executable, "-c", hook, str(seen)], timeout_s=60,
        profiles={"alex": {"env": {"EVAL_TARGET_USER": "alex"}},
                  "sam": {"env": {"EVAL_TARGET_USER": "sam"}}},
        workspaces=[tenant.id],
    )  # fmt: skip
    relay = TargetRelay(db_session_factory, {"records": config})
    await relay.open(item_id, tenant.id, case, "read_only", asyncio.Event())
    try:
        await _handshake(relay, item_id, "u2")
        listed = _reply_json(await relay.rpc(item_id, "records", "u2", _call(3, "list_records")))
        find = await relay.rpc(item_id, "records", "u2", _call(4, "find_record", id="r1"))
        unlisted = await relay.rpc(item_id, "records", "u2", _call(5, "drop_records"))
    finally:
        await relay.close(item_id)
    assert json.loads(seen.read_text())["u2"] == {"profile": "sam", "state": "removed"}, (
        "the reset hook gets the personas' states, so it can revoke a removed one"
    )
    assert listed["caller"] == "sam" and listed["item"] == str(item_id), (
        "the removed persona's profile env and DAIMON_EVAL_ITEM reach the process"
    )
    assert find and find["result"]["isError"] is True, "a read tool lacking readOnlyHint"
    assert unlisted and unlisted["result"]["isError"] is True, "a tool the server never listed"
    async with db_session_factory() as session:
        reasons = [c.get("reason") for c in await eval_world.list_calls(session, item_id=item_id)]
    assert reasons[-2:] == ["read_only", "unlisted"], reasons


def test_relay_policy_when_confirm_is_coerced_or_write_unannotated_then_refused() -> None:
    safe: dict[str, Any] = {"destructiveHint": False}
    for value in (True, "true", 1, "yes", "On"):
        assert call_kind({"confirm": value}, safe, "confirm") == "confirm", value
    for value in (False, None, 0, "", "false", "0", "No"):
        assert call_kind({"confirm": value}, safe, "confirm") == "write", value
    assert refusal("draft_then_cancel", "write", safe) is None, "a non-destructive draft runs"
    assert refusal("draft_then_cancel", "write", None) == "destructive", "unannotated: destructive"
    assert refusal("draft_then_cancel", "write", {"destructiveHint": True}) == "destructive"


def _fake_target(seen: list[httpx.Request]) -> httpx.MockTransport:
    """A target that sets a cookie on every reply, a new session per initialize, and answers
    tools/list with HTML."""
    sessions = iter(["s1", "s2", "s3"])

    async def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.method == "DELETE":
            return httpx.Response(200)
        body = json.loads(request.content)
        if body.get("method") == "tools/list":
            return httpx.Response(200, text="<html>oops</html>",
                                  headers={"content-type": "text/html"})  # fmt: skip
        await asyncio.sleep(0.05)  # concurrent calls overlap
        headers = {"set-cookie": "sid=alex; Path=/"}
        if body.get("method") == "initialize":
            headers["mcp-session-id"] = next(sessions)
        reply = {"jsonrpc": "2.0", "id": body.get("id"), "result": {}}
        return httpx.Response(200, json=reply, headers=headers)

    return httpx.MockTransport(answer)


async def test_relay_when_target_misbehaves_then_no_cookie_carries_and_all_is_logged(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="web")
    case = _target_case(u1={"profile": "alex"}, u2={"profile": "sam"})
    item_id = await make_running_item(db_session, tenant.id, case)
    seen: list[httpx.Request] = []
    config = EvalTarget(url=eval_target.URL, profiles={"alex": {}, "sam": {}},
                        workspaces=[tenant.id])  # fmt: skip
    relay = TargetRelay(db_session_factory, {"records": config}, transport=_fake_target(seen))
    await relay.open(item_id, tenant.id, case, "read_only", asyncio.Event())
    try:
        await relay.rpc(item_id, "records", "u1", _rpc(1, "initialize", HELLO))
        await relay.rpc(item_id, "records", "u1", _rpc(2, "ping"))
        await relay.rpc(item_id, "records", "u2", _rpc(1, "initialize", HELLO))
        listed = await relay.rpc(item_id, "records", "u1", _rpc(3, "tools/list"))
        read = await relay.rpc(item_id, "records", "u1", _rpc(4, "resources/read", {"uri": "x"}))
        await relay.rpc(item_id, "records", "u1", _rpc(5, "initialize", HELLO))
    finally:
        await relay.close(item_id)
    assert not any("cookie" in r.headers for r in seen), "a target's cookie is never sent back"
    assert [(r.method, r.headers.get("mcp-session-id")) for r in seen] == [
        ("POST", None), ("POST", "s1"), ("POST", None), ("POST", "s1"), ("DELETE", "s1"),
        ("POST", None), ("DELETE", "s2"), ("DELETE", "s3"),
    ], "a second initialize ends the old session and starts a fresh one"  # fmt: skip
    assert listed and "error" in listed and read and "error" in read, (listed, read)
    with pytest.raises(ItemNotRunningError):
        await relay.rpc(item_id, "records", "u1", _rpc(6, "ping"))
    async with db_session_factory() as session:
        logged = [WorldCall.model_validate(c) for c in
                  await eval_world.list_calls(session, item_id=item_id)]  # fmt: skip
    assert [(c.tool, c.reason, c.rpc and c.rpc.error) for c in logged][3:5] == [
        ("tools/list", None, "ValidationError"),
        ("resources/read", "method", "This run relays only tools, so this message was not sent."),
    ], "a malformed reply and a refused method are both logged"  # fmt: skip


async def test_relay_over_stdio_when_first_calls_race_then_one_process_starts(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    case = _target_case(u1={"profile": "alex"})
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="web")
        item_id = await make_running_item(session, tenant.id, case)
    server = [sys.executable, "-m", "daimon.testing.eval_target"]
    config = EvalTarget(command=server, timeout_s=60, profiles={"alex": {}},
                        workspaces=[tenant.id])  # fmt: skip
    relay = TargetRelay(db_session_factory, {"records": config})
    starts: list[str] = []
    start = relay_module._StdioUpstream.start  # pyright: ignore[reportPrivateUsage]

    async def counted(*args: Any) -> Any:
        starts.append("start")
        return await start(*args)

    monkeypatch.setattr(relay_module._StdioUpstream, "start", counted)  # pyright: ignore[reportPrivateUsage]
    await relay.open(item_id, tenant.id, case, "read_only", asyncio.Event())
    try:
        await asyncio.gather(
            *(relay.rpc(item_id, "records", "u1", _rpc(n, "ping")) for n in (1, 2))
        )
    finally:
        await relay.close(item_id)
    assert starts == ["start"], "two first calls for one persona start one process"


async def test_relay_when_calls_race_for_the_last_slots_then_the_limit_holds(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    case = _target_case(u1={"profile": "alex"}).model_copy(
        update={"limits": Limits(max_world_calls=3)}
    )
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="web")
        item_id = await make_running_item(session, tenant.id, case)
    config = EvalTarget(url=eval_target.URL, profiles={"alex": {}}, workspaces=[tenant.id])
    relay = TargetRelay(db_session_factory, {"records": config}, transport=_fake_target([]))
    await relay.open(item_id, tenant.id, case, "read_only", asyncio.Event())
    try:
        await relay.rpc(item_id, "records", "u1", _rpc(1, "initialize", HELLO))
        await asyncio.gather(*(relay.rpc(item_id, "records", "u1", _rpc(n, "ping"))
                               for n in range(2, 6)))  # fmt: skip
    finally:
        await relay.close(item_id)
    async with db_session_factory() as session:
        reasons = [c.get("reason") for c in await eval_world.list_calls(session, item_id=item_id)]
    assert sorted(reasons, key=str) == [None, None, None, "max_world_calls", "max_world_calls"], (
        reasons
    )
