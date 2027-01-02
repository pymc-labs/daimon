"""Every chat path that holds a message behind a running reply offers it to that reply.

The rule is one core helper, `daimon.core.turn.steering`: a self-hosted reply takes a
message its own person sends while it runs, and a message it did not take starts the
next reply (`packages/core/tests/turn/test_steering.py`). Each arrival site offers the
message, with a loader of the files it carries (`LOADERS`, read as a new reply reads them),
each thread drain finishes what a reply took (`steered=`), and each direct message burst
knows its messages' keys. The paths that never steer are in `NOT_STEERED`.
"""

import ast
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.discord.attachments import attached
from daimon.adapters.slack import direct_messages as slack_dms
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.attachments import InboundFile
from daimon.core.dm_debounce import DmBursts
from daimon.core.turn.steering import Attached
from pydantic import SecretStr

ROOT = Path(__file__).resolve().parents[2]
ADAPTERS = ROOT / "packages/adapters"

ARRIVALS = {
    "discord/daimon/adapters/discord/bot.py": "_queue_behind_inflight_turn",
    "discord/daimon/adapters/discord/commands/direct_messages.py": "on_message",
    "slack/daimon/adapters/slack/app.py": "_orchestrate",
    "slack/daimon/adapters/slack/direct_messages.py": "handle_direct_message",
    "teams/daimon/adapters/teams/app.py": "_orchestrate",
    # Agent chat over MCP, for agent keys and the hub, on any provider but Claude.
    "../core/daimon/core/agent_chat_turns.py": "_send",
}

# These arrivals await an answer lookup before offering the message. Their
# shared offer_for_answer call fences the running reply across that await.
FENCED = {
    "discord/daimon/adapters/discord/bot.py",
    "discord/daimon/adapters/discord/commands/direct_messages.py",
    "slack/daimon/adapters/slack/app.py",
    "slack/daimon/adapters/slack/direct_messages.py",
    "teams/daimon/adapters/teams/app.py",
}

# The loader each chat arrival offers with a message's files.
LOADERS = {
    "discord/daimon/adapters/discord/bot.py": "attached",
    "discord/daimon/adapters/discord/commands/direct_messages.py": "attached",
    "slack/daimon/adapters/slack/app.py": "_attached",
    "slack/daimon/adapters/slack/direct_messages.py": "_attached",
    "teams/daimon/adapters/teams/app.py": "_load",
}

NOT_STEERED = {
    "web": "the web app refuses a message while a reply runs, on every backend",
    "cli and scheduler": "no person sends a message into a running reply there",
    "dm wait off": "with the direct message wait Off, each message gets its own reply",
    "buttons and hand-overs": "a message carrying them waits for the next reply",
}


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text())


def _calls(node: ast.AST, name: str) -> list[ast.Call]:
    found: list[ast.Call] = []
    for call in ast.walk(node):
        if isinstance(call, ast.Call):
            func = call.func.value if isinstance(call.func, ast.Subscript) else call.func
            if getattr(func, "attr", getattr(func, "id", None)) == name:
                found.append(call)
    return found


def _offers(node: ast.AST, source: str) -> list[ast.Call]:
    if source in FENCED:
        assert not _calls(node, "offer"), f"{source}: answer lookup must use the shared fence"
        return _calls(node, "offer_for_answer")
    return _calls(node, "offer")


# The same arrival where messages are recorded (`slack_message_lifecycle`).
RECORDED = {"slack/daimon/adapters/slack/app.py": "_offer"}


@pytest.mark.parametrize(("source", "function"), [*ARRIVALS.items(), *RECORDED.items()])
def test_each_arrival_offers_the_message_to_the_running_reply(source: str, function: str) -> None:
    (found,) = [
        node
        for node in ast.walk(_tree(ADAPTERS / source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function
    ]
    assert _offers(found, source), f"{source}:{function} never offers a held message"


@pytest.mark.parametrize(
    ("source", "function", "loader"),
    [(s, f, LOADERS[s]) for s, f in (*ARRIVALS.items(), *RECORDED.items()) if s in LOADERS],
)
def test_each_chat_arrival_offers_a_messages_files_with_it(
    source: str, function: str, loader: str
) -> None:
    (found,) = [
        node
        for node in ast.walk(_tree(ADAPTERS / source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function
    ]
    for call in _offers(found, source):
        names = {getattr(n, "attr", getattr(n, "id", None)) for n in ast.walk(call)}
        assert loader in names, f"{source}: an offer leaves the message's files behind"


async def _read(data: bytes = b"hello") -> bytes:
    return data


async def _discord() -> Attached:
    file = SimpleNamespace(
        id=1, filename="notes.txt", url="https://cdn.example/n", size=5, content_type="text/plain"
    )
    file.read = _read
    return await attached(cast(Any, SimpleNamespace(content="see this", attachments=[file])))


async def _slack(dm: bool, monkeypatch: pytest.MonkeyPatch) -> Attached:
    file = {
        "id": "F1",
        "mimetype": "text/plain",
        "name": "notes.txt",
        "size": 5,
        "url_private": "https://files.slack.com/notes.txt",
        "url_private_download": "https://files.slack.com/notes.txt",
    }
    event = {"text": "see this", "files": [file], "channel": "D1", "ts": "1.0"}
    client = SimpleNamespace(token="xoxb-test")
    mcp = SimpleNamespace(app_root_url="https://daimon.example", jwt_secret=SecretStr("s" * 32))
    runtime = cast(Any, SimpleNamespace(settings=SimpleNamespace(mcp=mcp), http_client=None))
    if dm:

        async def resolve(runtime: Any, *, team_id: str) -> Any:
            return client

        monkeypatch.setattr(slack_dms, "resolve_web_client", resolve)
        return await slack_dms._attached(runtime, event, "T1")
    app = SlackApp.__new__(SlackApp)
    app.runtime = runtime
    return await app._attached(event, "T1", cast(Any, client))


async def _teams() -> Attached:
    app = TeamsApp.__new__(TeamsApp)
    app.runtime, app._reader = cast(Any, SimpleNamespace(http_client=None)), None
    app._bot_token = cast(Any, _read)
    url = "https://contoso.sharepoint.com/notes.txt"
    inbound = SimpleNamespace(
        files=[InboundFile(kind="shared_file", name="notes.txt", url=url)],
        kind="dm",
        text="see this",
        service_url=None,
    )
    load = app._load(cast(Any, inbound))
    assert load is not None
    for kind in ("dm", "channel"):  # a text alone needs no read, Graph's included
        assert app._load(cast(Any, SimpleNamespace(files=[], kind=kind))) is None
    return await load()


@pytest.mark.parametrize("surface", ["discord", "slack", "slack dm", "teams"])
async def test_each_loader_reads_a_message_as_a_new_reply_does(
    surface: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The discord loader serves its channel and private message alike."""
    loaded = await {
        "discord": _discord,
        "slack": lambda: _slack(False, monkeypatch),
        "slack dm": lambda: _slack(True, monkeypatch),
        "teams": _teams,
    }[surface]()
    assert loaded.text.endswith("see this")
    assert "notes.txt" in loaded.text, "the file's line, as a reply's"
    assert [file.name for file in loaded.files] == ["notes.txt"], "its bytes for the workspace"


def test_each_thread_drain_finishes_what_a_reply_took() -> None:
    drains = [
        (path.name, call)
        for path in ADAPTERS.glob("*/daimon/adapters/*/**/*.py")
        for call in _calls(_tree(path), "drain")
        if isinstance(call.func, ast.Attribute)
        and isinstance(call.func.value, ast.Attribute)
        and call.func.value.attr == "_thread_queue"
    ]
    assert len(drains) == 3, drains
    for name, call in drains:
        assert any(k.arg == "steered" for k in call.keywords), name


def test_each_direct_message_burst_knows_its_message_keys() -> None:
    bursts = [
        (path.name, call)
        for path in ADAPTERS.glob("*/daimon/adapters/*/**/*.py")
        for call in _calls(_tree(path), "DmBursts")
    ]
    assert len(bursts) == 3, bursts
    for name, call in bursts:
        assert len(call.args) == 2, f"{name} builds bursts without a message key"


def test_the_paths_that_never_steer_still_hold_their_reason() -> None:
    web = (ADAPTERS / "web/daimon/adapters/web/chat.py").read_text()
    assert "Wait for the answer to finish." in web, NOT_STEERED["web"]
    for platform in ("cli", "scheduler"):
        for path in (ADAPTERS / platform).glob("daimon/**/*.py"):
            assert not _calls(_tree(path), "offer"), NOT_STEERED["cli and scheduler"]
            assert not _calls(_tree(path), "offer_for_answer"), NOT_STEERED["cli and scheduler"]
    bursts: DmBursts[str, str] = DmBursts(str, str)
    bursts.open("chat", "first").seconds = 0
    assert bursts.join("chat", "second") is None, NOT_STEERED["dm wait off"]
