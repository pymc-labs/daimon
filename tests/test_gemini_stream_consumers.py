"""What each reader of a raw Gemini stream event takes from it.

An event may name another run: a child's, or none we know. So a stream event is not held to
the requested run's id, which is safe only while its readers take nothing of a run from it.
"""

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DRIVER = "packages/mux/mux/drivers/gemini/core.py"
REVIEWS = "packages/core/daimon/core/github_reviews"

#: Module, the loop's variable, a value taken out of the event -> the keys read from it.
READS = {
    # The driver: a wake-up to read the root again, a text preview, and an error's cursor.
    # Never `interaction`, an id, usage or steps.
    (DRIVER, "raw"): {"event_type", "status", "delta", "index", "event_id"},
    (DRIVER, "delta"): {"type", "text"},
    # The review worker follows its cost here. It is outside the rule because its transport
    # carries no dispatch check.
    (f"{REVIEWS}/workers.py", "event"): {"event_id", "usage", "interaction"},
    (f"{REVIEWS}/workers.py", "inner"): {"usage"},
}

#: Every non-test module outside `packages/mux` that calls `open_stream`, and what it gets.
CALLERS = {
    f"{REVIEWS}/workers.py": "raw Gemini events, with no check: see READS",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py": "a turn's frames",
    "packages/core/daimon/core/turn/driver.py": "a turn's frames",
    "packages/core/daimon/core/turn/gemini.py": "the driver's own events",
    "packages/core/daimon/core/turn/hosted_io.py": "the driver's own events",
    "packages/core/daimon/core/turn/io.py": "the driver's own events",
    "packages/core/daimon/core/turn/provider_gate.py": "another provider's stream",
}


def event_loop(module: str, variable: str) -> ast.AsyncFor:
    loops = [
        node
        for node in ast.walk(ast.parse((ROOT / module).read_text()))
        if isinstance(node, ast.AsyncFor)
        and isinstance(node.target, ast.Name)
        and node.target.id == variable
    ]
    assert len(loops) == 1, f"{module} has {len(loops)} loops over {variable!r}"
    return loops[0]


def keys_read(loop: ast.AsyncFor, name: str) -> set[object]:
    """The constant keys read from `name`. Any other use of it but a type test fails."""
    keys: set[object] = set()
    allowed: set[ast.AST] = set()
    for node in ast.walk(loop):
        match node:
            case ast.Subscript(value=ast.Name(id=found) as used, slice=ast.Constant(value=key)):
                pass
            case ast.Call(
                func=ast.Attribute(value=ast.Name(id=found) as used, attr="get"),
                args=[ast.Constant(value=key), *_],
            ):
                pass
            case ast.Call(func=ast.Name(id="isinstance"), args=[ast.Name() as used, _]):
                allowed.add(used)
                continue
            case _:
                continue
        if found == name:
            keys.add(key)
            allowed.add(used)
    for node in ast.walk(loop):
        if isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Load):
            assert node in allowed, f"line {node.lineno} hands {name!r} on whole"
    return keys


@pytest.mark.parametrize(
    ("module", "loop", "values"),
    [(DRIVER, "raw", ("raw", "delta")), (f"{REVIEWS}/workers.py", "event", ("event", "inner"))],
    ids=["driver", "review-worker"],
)
def test_a_raw_stream_event_is_read_for_the_listed_keys_only(
    module: str, loop: str, values: tuple[str, ...]
) -> None:
    body = event_loop(module, loop)
    assert {(module, value): keys_read(body, value) for value in values} == {
        place: keys for place, keys in READS.items() if place[0] == module
    }


def test_the_review_worker_has_no_dispatch_check() -> None:
    named = [p.name for p in (ROOT / REVIEWS).rglob("*.py") if "dispatch_check" in p.read_text()]
    assert named == [], "its stream takes usage from any run's event: compare the run first"


def test_every_caller_of_open_stream_is_listed() -> None:
    found: set[str] = set()
    for path in [*(ROOT / "packages").rglob("*.py"), *(ROOT / "apps").rglob("*.py")]:
        module = path.relative_to(ROOT)
        if module.parts[1] == "mux" or {"tests", ".venv", "node_modules"} & set(module.parts):
            continue
        text = path.read_text()
        if "open_stream" in text and any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "open_stream"
            for node in ast.walk(ast.parse(text))
        ):
            found.add(module.as_posix())
    assert found == set(CALLERS)
