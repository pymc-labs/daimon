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
    "../core/daimon/core/agent_chat_turns.py": "_send_with_key",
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


def test_live_and_replayed_taken_inputs_use_one_journal_hook() -> None:
    tree = _tree(ROOT / "packages/core/daimon/core/turn/hosted_io.py")
    classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}

    def method(cls: str, name: str) -> ast.AsyncFunctionDef:
        return next(
            node
            for node in classes[cls].body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == name
        )

    for route in ("accept_record", "replay"):
        assert _calls(method("HostedTurnIO", route), "_record_event")
        assert not _calls(method("HostedTurnIO", route), "record")
    assert not any(
        isinstance(node, ast.AsyncFunctionDef) and node.name in {"accept_record", "replay"}
        for node in classes["SelfHostedTurnIO"].body
    )
    hook = method("SelfHostedTurnIO", "_record_event")
    assert _calls(hook, "_record_event")
    assert not _calls(hook, "record")


def test_teams_personal_chat_uses_the_thread_replies_recorded_proof() -> None:
    tree = _tree(ADAPTERS / "teams/daimon/adapters/teams/app.py")
    burst = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_answer_burst"
    )
    assert any(
        keyword.arg == "recorded" for call in _calls(burst, "answer") for keyword in call.keywords
    )
    run = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_run_turns"
    )
    assert _calls(run, "reply_for")


def _production_paths() -> list[tuple[Path, Path]]:
    paths = []
    for root in ("packages", "apps", "docker", "defaults", "scripts"):
        for path in (ROOT / root).rglob("*.py"):
            relative = path.relative_to(ROOT)
            if "tests" not in relative.parts and relative.parts[:2] != ("packages", "testing"):
                paths.append((path, relative))
    return paths


def _offer_callers(paths: list[tuple[Path, Path]]) -> set[tuple[str, str, str]]:
    callers: set[tuple[str, str, str]] = set()

    class OfferCallers(ast.NodeVisitor):
        def __init__(self, path: str, tree: ast.Module) -> None:
            self.path = path
            self.owner = ""
            self.method = ""
            self.modules = {"steering"}
            self.functions: set[str] = set()
            parts = Path(path).parts
            package = list(parts[parts.index("daimon") : -1]) if "daimon" in parts else []
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom):
                    base = (
                        ".".join(
                            [
                                *package[: len(package) - node.level + 1],
                                *(node.module or "").split("."),
                            ]
                        ).rstrip(".")
                        if node.level
                        else node.module
                    )
                    if base == "daimon.core.turn":
                        self.modules.update(
                            alias.asname or alias.name
                            for alias in node.names
                            if alias.name == "steering"
                        )
                    if base == "daimon.core.turn.steering":
                        self.functions.update(
                            alias.asname or alias.name
                            for alias in node.names
                            if alias.name in {"offer", "register_offer"}
                        )
                if isinstance(node, ast.Import):
                    self.modules.update(
                        alias.asname
                        for alias in node.names
                        if alias.name == "daimon.core.turn.steering" and alias.asname is not None
                    )

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            previous, self.owner = self.owner, node.name
            self.generic_visit(node)
            self.owner = previous

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            previous, self.method = self.method, node.name
            self.generic_visit(node)
            self.method = previous

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            previous, self.method = self.method, node.name
            self.generic_visit(node)
            self.method = previous

        def visit_Call(self, node: ast.Call) -> None:
            direct = isinstance(node.func, ast.Name) and node.func.id in self.functions
            module = (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in {"offer", "register_offer"}
                and (
                    isinstance(node.func.value, ast.Name)
                    and node.func.value.id in self.modules
                    or isinstance(node.func.value, ast.Attribute)
                    and ast.unparse(node.func.value) == "daimon.core.turn.steering"
                )
            )
            if direct or module:
                callers.add((self.path, self.owner, self.method))
            self.generic_visit(node)

    for path, relative in paths:
        source = path.read_text()
        if "steering" in source:
            tree = ast.parse(source)
            OfferCallers(str(relative), tree).visit(tree)
    return callers


def _assert_offer_callers(paths: list[tuple[Path, Path]]) -> None:
    assert _offer_callers(paths) == {
        ("packages/core/daimon/core/turn/thread_queue.py", "HeldThreads", "offer"),
        ("packages/core/daimon/core/dm_debounce.py", "DmBurst", "offer"),
        ("packages/core/daimon/core/agent_chat_turns.py", "AgentChats", "_send_with_key"),
        ("packages/core/daimon/core/agent_chat_turns.py", "AgentChats", "recover_offer"),
    }


def test_every_offer_caller_keeps_a_key_until_the_next_reply_decision() -> None:
    _assert_offer_callers(_production_paths())
    core = ROOT / "packages/core/daimon/core"
    chats = next(
        node
        for node in _tree(core / "agent_chat_turns.py").body
        if isinstance(node, ast.ClassDef) and node.name == "AgentChats"
    )
    send = next(
        node
        for node in chats.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_send_with_key"
    )
    wrapper = next(
        node
        for node in chats.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_send"
    )
    assert _calls(wrapper, "_send_with_key"), "the public send path must enter the keyed offer"
    assert any(
        keyword.arg == "offer_key"
        for call in _calls(send, "queue_next")
        for keyword in call.keywords
    ), "an uncertain MCP offer must keep its key in the durable queue"
    assert min(call.lineno for call in _calls(send, "partition_followups")) < min(
        call.lineno for call in _calls(send, "begin_turn")
    ), "a completed turn must check the key before starting another reply"
    assert any(
        keyword.arg == "resolve_unsettled"
        and isinstance(keyword.value, ast.Constant)
        and keyword.value.value is False
        for call in _calls(send, "partition_followups")
        for keyword in call.keywords
    ), "a locked send must not await the harness"
    run = next(
        node
        for node in chats.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_run"
    )
    assert min(call.lineno for call in _calls(run, "wait_recovery")) < min(
        call.lineno for call in _calls(run, "_finish_turn")
    ), "a recovered offer's false answer must reach the durable finish decision"
    reattach = next(
        node
        for node in chats.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "reattach"
    )
    assert _calls(reattach, "recoverable_offer")
    assert "claimed.next_turn_id" not in ast.unparse(reattach)
    assert "claimed.next_message" not in ast.unparse(reattach)
    for path, owner, methods in (
        ("turn/thread_queue.py", "ThreadQueue", ("_pop",)),
        ("dm_debounce.py", "DmBurst", ("answer", "ask_again")),
        ("stores/agent_chat_conversations.py", None, ("_next_reply",)),
    ):
        tree = _tree(core / path)
        nodes = (
            ast.walk(tree)
            if owner is None
            else next(
                node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == owner
            ).body
        )
        for name in methods:
            method = next(
                node
                for node in nodes
                if isinstance(node, ast.AsyncFunctionDef) and node.name == name
            )
            assert _calls(method, "partition_followups"), (path, name)
    store = _tree(core / "stores/agent_chat_conversations.py")
    finish = next(
        node
        for node in store.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "finish_turn"
    )
    assert _calls(finish, "_next_reply"), "a queued MCP message needs reconciliation at start"
    next_reply = next(
        node
        for node in store.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_next_reply"
    )
    assert any(
        keyword.arg == "resolve_unsettled"
        and isinstance(keyword.value, ast.Constant)
        and keyword.value.value is False
        for call in _calls(next_reply, "partition_followups")
        for keyword in call.keywords
    ), "a locked finish must not await the harness"


def test_mutable_queue_fields_cannot_supply_taken_input_evidence() -> None:
    store = _tree(ROOT / "packages/core/daimon/core/stores/agent_chat_conversations.py")
    methods = {node.name: node for node in store.body if isinstance(node, ast.AsyncFunctionDef)}
    for name in ("queued_text_for_input", "_offered_text", "recorded_taken"):
        text = ast.unparse(methods[name])
        assert not any(
            f".next_{field}" in text for field in ("message", "role", "role_ids", "sender")
        ), name
    assert _calls(methods["queued_text_for_input"], "_offered_text")
    assert _calls(methods["recoverable_offer"], "_offered_text")
    host = _tree(ROOT / "packages/core/daimon/core/turn/hosted_io.py")
    selfhosted = next(
        node
        for node in host.body
        if isinstance(node, ast.ClassDef) and node.name == "SelfHostedTurnIO"
    )
    taken_key = next(
        node
        for node in selfhosted.body
        if isinstance(node, ast.FunctionDef) and node.name == "_taken_key"
    )
    assert "_steer_messages" not in ast.unparse(taken_key)

    # Every current read is classified as queued work, an exact comparison
    # against saved proof, or live text enrichment. A new read needs review.
    fields = {
        "next_turn_id",
        "next_message",
        "next_sender",
        "next_role",
        "next_role_ids",
        "_steer_messages",
    }

    def reads(path: Path) -> dict[str, dict[str, int]]:
        found = {}
        for node in ast.walk(_tree(path)):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            names = [
                child.attr
                for child in ast.walk(node)
                if isinstance(child, ast.Attribute)
                and isinstance(child.ctx, ast.Load)
                and child.attr in fields
            ]
            if names:
                found[node.name] = {name: names.count(name) for name in set(names)}
        return found

    assert reads(ROOT / "packages/core/daimon/core/stores/agent_chat_conversations.py") == {
        "_queued": {
            "next_message": 2,
            "next_turn_id": 2,
            "next_role": 1,
            "next_role_ids": 1,
            "next_sender": 2,
        },
        "queued_text_for_input": {"next_turn_id": 1},
        "recoverable_offer": {
            "next_turn_id": 3,
            "next_message": 2,
            "next_sender": 2,
            "next_role": 1,
            "next_role_ids": 1,
        },
        "record_processed_offer": {"next_turn_id": 1, "next_message": 1},
        "_next_reply": {"next_message": 1},
        "queue_next": {"next_turn_id": 3, "next_message": 3},
        "finish_turn": {
            "next_turn_id": 1,
            "next_message": 1,
            "next_sender": 1,
            "next_role": 1,
            "next_role_ids": 1,
        },
    }
    assert reads(ROOT / "packages/core/daimon/core/agent_chat_turns.py") == {
        "_send_with_key": {"next_turn_id": 1}
    }
    assert reads(ROOT / "packages/core/daimon/core/turn/hosted_io.py") == {
        "_record_event": {"_steer_messages": 1},
        "_steer": {"_steer_messages": 1},
    }


@pytest.mark.parametrize(
    "import_line,call",
    [
        ("from daimon.core.turn import steering as steer", "steer.offer(None, '', '', 'key')"),
        (
            "from daimon.core.turn.steering import offer as send_offer",
            "send_offer(None, '', '', 'key')",
        ),
        ("from .steering import offer as send_offer", "send_offer(None, '', '', 'key')"),
        ("from . import steering as steer", "steer.offer(None, '', '', 'key')"),
    ],
)
@pytest.mark.parametrize("local_import", [False, True])
def test_an_adapter_offer_cannot_escape_the_caller_scan(
    tmp_path: Path, import_line: str, call: str, local_import: bool
) -> None:
    relative = (
        Path("packages/core/daimon/core/turn/planted.py")
        if import_line.startswith("from .")
        else Path("packages/adapters/planted.py")
    )
    planted = tmp_path / relative
    planted.parent.mkdir(parents=True)
    source = (
        f"async def send():\n    {import_line}\n    {call}\n"
        if local_import
        else f"{import_line}\nasync def send():\n    {call}\n"
    )
    planted.write_text(source)
    with pytest.raises(AssertionError):
        _assert_offer_callers([*_production_paths(), (planted, relative)])


@pytest.mark.parametrize(("source", "function"), ARRIVALS.items())
def test_each_arrival_offers_the_message_to_the_running_reply(source: str, function: str) -> None:
    (found,) = [
        node
        for node in ast.walk(_tree(ADAPTERS / source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function
    ]
    assert _calls(found, "offer"), f"{source}:{function} never offers a held message"


@pytest.mark.parametrize(("source", "loader"), LOADERS.items())
def test_each_chat_arrival_offers_a_messages_files_with_it(source: str, loader: str) -> None:
    (found,) = [
        node
        for node in ast.walk(_tree(ADAPTERS / source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == ARRIVALS[source]
    ]
    for call in _calls(found, "offer"):
        names = {getattr(n, "attr", getattr(n, "id", None)) for n in ast.walk(call.args[-1])}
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
    bursts: DmBursts[str, str] = DmBursts(str, str)
    bursts.open("chat", "first").seconds = 0
    assert bursts.join("chat", "second") is None, NOT_STEERED["dm wait off"]
