"""scripts/ci/rules_check.py: what the model is given, which findings survive, and the one comment."""

import importlib.util
import json
import subprocess
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = _ROOT / "scripts/ci/rules_check.py"
_spec = importlib.util.spec_from_file_location("rules_check", _SCRIPT)
assert _spec and _spec.loader
check = importlib.util.module_from_spec(_spec)
sys.modules["rules_check"] = check
_spec.loader.exec_module(check)

RULE = "Do not patch our own code in a test."


def _commit(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "x"], check=True)


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    monkeypatch.chdir(tmp_path)
    _commit(tmp_path, {"AGENTS.md": RULE, "a.py": "one\ntwo\nthree\n", "uv.lock": "x\n"})
    return tmp_path


def _answer(*findings: dict[str, object]) -> dict[str, Any]:
    # synthetic: the envelope of a chat completion, as observed on 26 December 2026.
    content = json.dumps({"findings": list(findings)})
    return {"choices": [{"message": {"content": content}, "finish_reason": "stop"}]}


def _finding(**changes: object) -> dict[str, object]:
    return {"rule": RULE, "file": "a.py", "quote": "new", "problem": "p", "fix": "f", **changes}


def test_the_model_sees_the_whole_file_with_the_change_marked(repo: Path) -> None:
    _commit(repo, {"a.py": "one\nnew\nthree\n", "uv.lock": "y\n"})
    sources, unread = check.read_change("HEAD^1", "HEAD")
    assert [(source.path, source.added) for source in sources] == [("a.py", {2: "new"})]
    assert sources[0].text == "1  one\n- -two\n2 +new\n3  three"
    assert unread == []


def test_a_large_change_keeps_the_changed_lines_then_names_what_was_not_read(repo: Path) -> None:
    long = [f"line {n}" for n in range(1000)]
    _commit(repo, {"big.py": "\n".join(long)})
    long[500] = "changed"
    _commit(repo, {"big.py": "\n".join(long), "small.py": "new\n"})
    sources, unread = check.read_change("HEAD^1", "HEAD", limit=2000)
    assert {source.path: source.added for source in sources} == {
        "big.py": {501: "changed"},
        "small.py": {1: "new"},
    }
    assert "line 0\n" not in sources[0].text and unread == []
    sources, unread = check.read_change("HEAD^1", "HEAD", limit=50)
    assert [source.path for source in sources] == ["small.py"] and unread == ["big.py"]


@pytest.mark.parametrize(
    ("changes", "kept"),
    [
        ({}, True),
        ({"rule": "copied logic"}, True),
        ({"quote": "  a   brand new line "}, True),
        ({"rule": "Never write a test at all, ever."}, False),
        ({"rule": "Do not"}, False),
        ({"quote": "an old line"}, False),
        ({"quote": ""}, False),
        ({"file": "b.py"}, False),
    ],
)
def test_a_finding_needs_a_real_rule_and_a_real_added_line(
    changes: dict[str, object], kept: bool
) -> None:
    source = check.Source("a.py", "", {7: "    a brand new line"})
    row = (
        _finding(quote="a brand new line", **changes)
        if "quote" not in changes
        else _finding(**changes)
    )
    result = check.read_answer(_answer(row), RULE, [source])
    assert [finding.line for finding in result.findings] == ([7] if kept else [])
    assert len(result.dropped) == (not kept)


@pytest.mark.parametrize(
    "answer",
    [
        {},
        {"choices": []},
        {"choices": [{"message": {"content": None}, "finish_reason": "length"}]},
        {"choices": [{"message": {"content": '{"findings": ["text"]}'}}]},
    ],
)
def test_an_unreadable_answer_is_not_a_clean_one(answer: dict[str, Any]) -> None:
    with pytest.raises(check.NoAnswer):
        check.read_answer(answer, RULE, [])


def test_model_text_cannot_mention_link_or_draw() -> None:
    text = check.plain("@team see #12 [x](https://e.com) <img src=x> **b** www.e.com")
    for live in ("@team", "#12", "[x](", "https://", "<img", "**b", "www.e"):
        assert live not in text.replace("\\[", "").replace("\\<", "").replace("\\*", "")


class _GitHub(BaseHTTPRequestHandler):
    """The four issue-comment calls the script makes. documented: docs.github.com REST reference."""

    comments: dict[int, dict[str, Any]]

    def _reply(self, status: int, body: object = None) -> None:
        self.send_response(status)
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def _body(self) -> str:
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))["body"]

    def do_GET(self) -> None:
        self._reply(200, list(self.comments.values()))

    def do_POST(self) -> None:
        new = max(self.comments, default=0) + 1
        self.comments[new] = {"id": new, "body": self._body(), "user": {"login": check.AUTHOR}}
        self._reply(201, self.comments[new])

    def do_PATCH(self) -> None:
        number = int(self.path.rsplit("/", 1)[-1])
        self.comments[number]["body"] = self._body()
        self._reply(200, self.comments[number])

    def do_DELETE(self) -> None:
        del self.comments[int(self.path.rsplit("/", 1)[-1])]
        self._reply(204)

    def log_message(self, format: str, *args: object) -> None: ...


@pytest.fixture
def github() -> Iterator[Any]:
    person = {"id": 1, "body": check.MARK + " copied", "user": {"login": "someone"}}
    handler = type("Handler", (_GitHub,), {"comments": {1: person}})
    server = HTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}).start()
    yield check.GitHub("o/r", 5, "t", f"http://127.0.0.1:{server.server_port}"), handler
    server.shutdown()
    server.server_close()


def test_a_pull_request_has_one_comment_and_loses_it_when_clean(github: Any) -> None:
    client, server = github
    for body in (None, f"{check.MARK} first", f"{check.MARK} second"):
        client.replace(body)
    assert [row["body"] for row in server.comments.values()][1:] == [f"{check.MARK} second"]
    client.replace(None)
    assert list(server.comments) == [1], "a person's comment stays"


def test_the_comment_names_the_rule_the_line_and_what_was_not_read() -> None:
    finding = check.Finding(RULE, "a.py", 7, "It never runs.", "Pass it in.")
    body = check.render(check.Result([finding] * 9, unread=["big.py"]), "o/r", "abc")
    assert body.startswith(check.MARK)
    assert "**[`a.py:7`](https://github.com/o/r/blob/abc/a.py#L7)**" in body
    assert f"> {RULE}" in body and "It never runs." in body and "Instead: Pass it in." in body
    assert body.count("Instead:") == 8 and "1 more" in body and "`big.py`" in body


@pytest.mark.parametrize(
    ("body", "line"),
    [
        ("## Proof\nProbe: <!-- hint --> none: no wire change\n", "none: no wire change"),
        ("Probe: <!-- hint -->\nRisk: routine", "(none given)"),
        ("", "(none given)"),
    ],
)
def test_the_probe_line_is_read_from_the_description(body: str, line: str) -> None:
    assert check.probe_line(body) == line


def test_without_a_key_it_says_so_and_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("GITHUB_EVENT_PATH", raising=False)
    done = subprocess.run(
        [sys.executable, str(_SCRIPT)], capture_output=True, text=True, check=True, cwd=_ROOT
    )
    assert "Not checked: no model key" in done.stdout


def test_a_fork_never_reaches_the_key() -> None:
    path = _ROOT / ".github/workflows/rules-check.yml"
    workflow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
    assert list(workflow["on"]) == ["pull_request"]
    job = workflow["jobs"]["rules-check"]
    same_repo = "github.event.pull_request.head.repo.full_name == github.repository"
    assert job["if"].startswith(f"{same_repo} && ")
    assert job["permissions"] == {"contents": "read", "pull-requests": "write"}


def test_the_model_request_goes_only_to_hosts_that_keep_nothing() -> None:
    assert check.PROVIDER["zdr"] is True and check.PROVIDER["data_collection"] == "deny"
