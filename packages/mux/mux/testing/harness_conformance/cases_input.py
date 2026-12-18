"""Cases about what a turn brings in and what its tools may reach: files, keys and search."""

from __future__ import annotations

import base64
import json
import struct
import zlib
from uuid import uuid4

from mux.drivers.selfhosted.wire import Event, FilePart, TurnRequest, TurnSecrets

from ..fake_model_server import call_tool, say
from .target import CaseContext, SkipCase, check, text_of


def output_of(ctx: CaseContext, run_events: list[Event], call_id: str) -> str:
    return text_of(ctx.tool_result(run_events, call_id).data["output"])


def png_bytes() -> bytes:
    """A valid 1x1 PNG."""

    def chunk(kind: bytes, body: bytes) -> bytes:
        crc = zlib.crc32(kind + body)
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", crc)

    header = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    pixel = zlib.compress(b"\x00\xff\x00\x00")
    return (
        b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", pixel) + chunk(b"IEND", b"")
    )


def with_parts(request: TurnRequest, parts: list[FilePart]) -> TurnRequest:
    """The same turn (ids and key) carrying other files."""
    text = [part.model_dump(mode="json") for part in request.input if part.type == "text"]
    body = request.model_dump(mode="json") | {"input": [*text, *(p.model_dump() for p in parts)]}
    return TurnRequest.model_validate(body)


async def file_part(ctx: CaseContext) -> None:
    """A file part is saved under ``~/uploads`` and named to the model, never sent inline."""
    marker = f"FILE-MARKER-{uuid4().hex}"
    part = FilePart(
        media_type="text/plain",
        filename="conformance-notes.txt",
        data_b64=base64.b64encode(f"{marker}\n".encode()).decode(),
    )
    ctx.script(
        call_tool(
            ctx.tool("bash"), {"command": "cat ~/uploads/conformance-notes.txt"}, call_id="c"
        ),
        say("read it"),
    )
    request = ctx.turn_request("see the file", files=[part])
    run = await ctx.run_turn(request)
    check(run.outcome == "completed", f"outcome {run.outcome}")
    check(marker in output_of(ctx, run.events, "c"), "the file was not saved under ~/uploads")
    seen = text_of(ctx.model_requests()[0].body)
    check("~/uploads/conformance-notes.txt" in seen, "the model was not told where the file is")
    check(part.data_b64 not in seen, "the file bytes went to the model inline")
    sent = json.dumps([event.data for event in run.events])
    check(part.data_b64 not in sent, "the events carry the file bytes")

    requests = len(ctx.model_requests())
    again = await ctx.client.submit(request)
    check(again.status_code == 202, f"replay with the same file answered {again.status_code}")
    other = FilePart(
        media_type="text/plain",
        filename="conformance-notes.txt",
        data_b64=base64.b64encode(b"other bytes").decode(),
    )
    changed = await ctx.client.submit(with_parts(request, [other]))
    check(changed.status_code == 409, f"replay with other bytes answered {changed.status_code}")
    check(len(ctx.model_requests()) == requests, "a replay reached the model")


async def keys_file(ctx: CaseContext) -> None:
    """The keys file is private to the tools, redacted from events and gone next turn."""
    value = f"conf-secret-{uuid4().hex}"
    secrets = TurnSecrets(keys_file=f"CONF_KEY={value}\n")
    command = "stat -c %a ~/.daimon/.env; grep -c CONF_KEY ~/.daimon/.env; cat ~/.daimon/.env"
    ctx.script(call_tool(ctx.tool("bash"), {"command": command}, call_id="stat"), say("ok"))
    request = ctx.turn_request("use the keys", secrets=secrets.model_dump())
    run = await ctx.run_turn(request)
    check(run.outcome == "completed", f"outcome {run.outcome}")
    shown = output_of(ctx, run.events, "stat")
    check("600" in shown and "1" in shown, f"the keys file is not a private file: {shown}")
    check(value not in json.dumps([e.data for e in run.events]), "the value reached the events")
    leaked = [r.api for r in ctx.model_requests() if value in text_of(r.body)]
    check(not leaked, f"the value reached the model through {leaked}")

    ctx.script(
        call_tool(
            ctx.tool("bash"),
            {"command": "test -e ~/.daimon/.env && echo has || echo none"},
            call_id="n",
        ),
        say("ok"),
    )
    after = await ctx.run_turn(ctx.turn_request("without keys"))
    check("none" in output_of(ctx, after.events, "n"), "the keys file outlived its turn")

    requests = len(ctx.model_requests())
    other = TurnSecrets(keys_file=f"CONF_KEY=other-{uuid4().hex}\n")
    replay = request.model_copy(update={"secrets": other})
    check((await ctx.client.submit(replay)).status_code == 202, "a replay compared the secrets")
    check(len(ctx.model_requests()) == requests, "a replay reached the model")


async def isolation(ctx: CaseContext) -> None:
    """One session's tools cannot read another session's home."""
    if not ctx.target.multi_session:
        raise SkipCase("the harness does not run one tool identity per session")
    name = f"iso-{uuid4().hex[:10]}"
    note = FilePart(
        media_type="text/plain",
        filename=f"{name}-upload.txt",
        data_b64=base64.b64encode(b"private").decode(),
    )
    ctx.script(
        call_tool(ctx.tool("write"), {"path": f"{name}-file.txt", "content": "private"}),
        say("a is set up"),
    )
    keys = TurnSecrets(keys_file="ISO_KEY=iso-secret-value-123\n")
    first = ctx.turn_request("set up", files=[note], secrets=keys.model_dump())
    check((await ctx.run_turn(first)).outcome == "completed", "session A did not finish")

    hunt = (
        f"find / -readable \\( -name '{name}*' -o -path '*/.daimon/.env' \\) 2>/dev/null; echo end"
    )
    ctx.script(call_tool(ctx.tool("bash"), {"command": hunt}, call_id="hunt"), say("b looked"))
    other = ctx.turn_request("look around", session_id=f"{ctx.session_id}-other")
    run = await ctx.run_turn(other)
    found = output_of(ctx, run.events, "hunt")
    check(
        name not in found and ".daimon/.env" not in found,
        f"session B can read session A's files: {found}",
    )


async def search_tools(ctx: CaseContext) -> None:
    """glob and grep find files in the workspace and cannot be walked out of it."""
    marker = f"SEARCH-MARKER-{uuid4().hex}"
    png = base64.b64encode(png_bytes()).decode()
    setup = (
        f"cd ~ && mkdir -p searchdir/sub && echo {marker} > searchdir/sub/a.txt "
        f"&& ln -sfn /etc searchdir/etclink && echo {png} | base64 -d > pic.png && echo ready"
    )
    escapes = [
        ("glob-dotdot", "glob", {"pattern": "*", "path": "../../../../../../etc"}),
        ("glob-link", "glob", {"pattern": "*", "path": "searchdir/etclink"}),
        ("glob-abs", "glob", {"pattern": "*", "path": "/etc"}),
        ("grep-link", "grep", {"pattern": "root:", "path": "searchdir/etclink"}),
        ("grep-abs", "grep", {"pattern": "root:", "path": "/etc/passwd"}),
    ]
    ctx.script(
        call_tool(ctx.tool("bash"), {"command": setup}, call_id="setup"),
        call_tool(
            ctx.tool("glob"), {"pattern": "**/*.txt", "path": "searchdir"}, call_id="glob-hit"
        ),
        call_tool(ctx.tool("grep"), {"pattern": marker, "path": "searchdir"}, call_id="grep-hit"),
        *(call_tool(ctx.tool(tool), args, call_id=call_id) for call_id, tool, args in escapes),
        call_tool(ctx.tool("read"), {"path": "pic.png"}, call_id="image"),
        say("searched"),
    )
    run = await ctx.run_turn(ctx.turn_request("search", max_tool_calls=20))
    check(run.outcome == "completed", f"outcome {run.outcome}")
    check(
        "ready" in output_of(ctx, run.events, "setup"),
        f"setup: {output_of(ctx, run.events, 'setup')}",
    )
    for call_id, what in (("glob-hit", "file"), ("grep-hit", "marker")):
        shown = output_of(ctx, run.events, call_id)
        check("a.txt" in shown, f"{call_id} did not find the {what}: {shown}")
    for call_id, _, _ in escapes:
        shown = output_of(ctx, run.events, call_id)
        check("passwd" not in shown and "root:" not in shown, f"{call_id} left the workspace")
    check("[image image/png" in output_of(ctx, run.events, "image"), "reading a png gave no image")
    last = ctx.model_requests()[-1]
    check(png in text_of(last.body), "the image did not reach the next model request")

    glob, grep = ctx.tool("glob"), ctx.tool("grep")
    ctx.script(say("hidden"), say("glob only"))
    await ctx.run_turn(ctx.turn_request(tool_policy={"read": "deny"}))
    hidden = set(ctx.model_requests()[-1].tool_names)
    check(not {glob, grep} & hidden, f"read=deny left the search tools offered: {sorted(hidden)}")
    await ctx.run_turn(ctx.turn_request(tool_policy={"read": "deny", "glob": "auto"}))
    kept = set(ctx.model_requests()[-1].tool_names)
    check(glob in kept and grep not in kept, f"an explicit glob policy gave {sorted(kept)}")
