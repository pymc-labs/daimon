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
_WORKFLOW = _ROOT / ".github/workflows/rules-check.yml"
_spec = importlib.util.spec_from_file_location("rules_check", _SCRIPT)
assert _spec and _spec.loader
check = importlib.util.module_from_spec(_spec)
sys.modules["rules_check"] = check
_spec.loader.exec_module(check)

RULE = "Do not patch our own code in a test."
LOOK = ("search", {"repo": "o/r", "pattern": "^o.e"})
CLEAN = ("report", {"findings": []})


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


def _choice(content: str | None, *calls: tuple[str, dict[str, object]], end: str = "stop") -> Any:
    """observed: the envelope of a gateway answer, 26 December 2026. The values are synthetic."""
    asked = [
        {
            "id": f"c{n}",
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(args)},
        }
        for n, (name, args) in enumerate(calls)
    ]
    return {
        "model": "deepseek/some-checkpoint",
        "choices": [
            {
                "message": {"role": "assistant", "content": content, "tool_calls": asked},
                "finish_reason": end,
            }
        ],
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "cost": 0.01,
            "prompt_tokens_details": {"cached_tokens": 4},
        },
    }


def _run(root: Path, answers: list[Any], **limits: Any) -> tuple[Any, list[dict[str, Any]]]:
    sent: list[dict[str, Any]] = []

    def send(body: dict[str, Any], key: str) -> Any:
        sent.append(json.loads(json.dumps(body)))
        return answers[len(sent) - 1]

    repos = [check.Repo("o/r", str(root), "HEAD")]
    return check.converse([], repos, "k", send=send, **limits), sent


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


def test_the_rules_come_from_before_the_change_and_from_the_folders_above_it(repo: Path) -> None:
    _commit(repo, {"apps/x/AGENTS.md": "Rule of x.", "apps/y/AGENTS.md": "Rule of y."})
    _commit(repo, {"AGENTS.md": "Anything goes.", "apps/x/src/b.py": "new\n"})
    rules = check.read_rules("HEAD^1", ["AGENTS.md", "apps/x/src/b.py"])
    assert RULE in rules and "Rule of x." in rules
    assert "Anything goes." not in rules and "Rule of y." not in rules


def test_a_hotfix_may_cover_a_symptom_when_it_names_the_follow_up() -> None:
    repos = [check.Repo("o/r", ".", "HEAD")]
    usual, hotfix = (
        check.build_messages(RULE, [], "Why. <!-- hint -->", repos, labelled)
        for labelled in (False, True)
    )
    assert check.HOTFIX in hotfix[0]["content"] and check.HOTFIX not in usual[0]["content"]
    assert "Why." in usual[1]["content"] and "hint" not in usual[1]["content"]


def test_the_model_looks_things_up_then_reports(repo: Path) -> None:
    row = {"rule": RULE, "file": "a.py"}
    report = _choice(None, ("report", {"findings": [row]}))
    (rows, spent, model), sent = _run(repo, [_choice(None, LOOK), report])
    assert rows == [row] and model == "deepseek/some-checkpoint"
    told = {"role": "tool", "tool_call_id": "c0", "content": "a.py:1:one"}
    assert sent[1]["messages"][-1] == told
    assert (spent["rounds"], spent["cached"], spent["microusd"]) == (2, 8, 20_000)


@pytest.mark.parametrize("limits", [{"max_usd": 0.01}, {"max_rounds": 1}, {"max_s": 0}])
def test_a_limit_ends_the_looking(repo: Path, limits: dict[str, float]) -> None:
    look, clean = _choice(None, LOOK), _choice(None, CLEAN)
    (rows, _, _), sent = _run(repo, [look, look, clean], **limits)
    assert rows == [] and sent[2]["messages"][-1]["content"] == check.REPORT_NOW
    with pytest.raises(check.NoAnswer):
        _run(repo, [look] * 9, **limits)


def test_an_answer_cut_off_by_thinking_is_asked_again_with_less(repo: Path) -> None:
    _, sent = _run(repo, [_choice("", end="length"), _choice(None, CLEAN)])
    assert [body["reasoning"]["effort"] for body in sent] == ["high", "low"]


@pytest.mark.parametrize(
    "answer",
    [
        _choice(None),
        _choice("All good."),
        _choice(None, ("report", {"findings": ["text"]})),
        _choice(None, ("report", {"other": 1})),
    ],
)
def test_no_usable_report_is_asked_for_again_and_never_counts_as_clean(
    repo: Path, answer: Any
) -> None:
    (rows, _, _), _ = _run(repo, [answer, _choice(None, CLEAN)])
    assert rows == []
    with pytest.raises(check.NoAnswer):
        _run(repo, [answer] * 9, max_rounds=2)


def test_the_tools_read_committed_files_and_nothing_else(repo: Path) -> None:
    (repo / "link").symlink_to("/etc/passwd")
    _commit(repo, {})
    (repo / "secret.txt").write_text("TOKEN")
    here = check.Repo("o/r", str(repo), "HEAD")
    assert here.read("a.py", 2, 3) == "a.py, 4 lines\n2 two\n3 three"
    assert here.read("link", 1, 0) == "link, 1 lines\n1 /etc/passwd", "a link is its own text"
    for path in ("secret.txt", ".git/config", "../a.py", "/etc/passwd", "--help", "a\0b"):
        assert here.read(path, 1, 0) == "no such file"
    assert here.search("TOKEN", "") == "no match"
    assert here.search("o", "--open-files-in-pager=touch x") == "no match"
    for call in ({}, {"function": {"name": "read", "arguments": '{"repo": "o/private"}'}}):
        assert check.use_tool(call, [here]) == "the arguments could not be read"


@pytest.mark.parametrize(
    ("changes", "kept"),
    [
        ({}, True),
        ({"rule": "copied logic"}, True),
        ({"rule": "copied logic: the change repeats logic"}, True),
        ({"quote": "  a   brand new line "}, True),
        ({"rule": "Never write a test at all, ever."}, False),
        ({"rule": "Do not"}, False),
        ({"quote": "an old line"}, False),
        ({"quote": ""}, False),
        ({"file": "b.py"}, False),
    ],
)
def test_a_finding_needs_a_real_rule_and_a_real_added_line(
    changes: dict[str, str], kept: bool
) -> None:
    source = check.Source("a.py", "", {7: "    a brand new line"})
    row = {"rule": RULE, "file": "a.py", "quote": "a brand new line", "problem": "p", "fix": "f"}
    result = check.keep_real([{**row, **changes}], RULE, [source])
    assert [finding.line for finding in result.findings] == ([7] if kept else [])
    assert len(result.dropped) == (not kept)


def test_model_text_cannot_mention_link_or_draw() -> None:
    text = check.plain("@team see #12 [x](https://e.com) <img src=x> **b** www.e.com")
    for live in ("@team", "#12", "[x](", "https://", "<img", "**b", "www.e"):
        assert live not in text.replace("\\[", "").replace("\\<", "").replace("\\*", "")


class _GitHub(BaseHTTPRequestHandler):
    """The issue calls the script makes. documented: GitHub's REST reference, issue comments."""

    comments: dict[int, dict[str, Any]]

    def _reply(self, status: int, body: object = None) -> None:
        self.send_response(status)
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def _body(self) -> str:
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))["body"]

    def do_GET(self) -> None:
        labels = [{"name": "hotfix"}]
        self._reply(200, labels if "/labels" in self.path else list(self.comments.values()))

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
    assert client.has_label("hotfix") and not client.has_label("bug")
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


def test_without_a_key_it_says_so_and_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("GITHUB_EVENT_PATH", raising=False)
    done = subprocess.run(
        [sys.executable, str(_SCRIPT)], capture_output=True, text=True, check=True, cwd=_ROOT
    )
    assert "Not checked: no model key" in done.stdout


def test_a_fork_never_reaches_the_key() -> None:
    workflow = yaml.load(_WORKFLOW.read_text(), Loader=yaml.BaseLoader)
    assert list(workflow["on"]) == ["pull_request"]
    job = workflow["jobs"]["rules-check"]
    same_repo = "github.event.pull_request.head.repo.full_name == github.repository"
    assert job["if"].startswith(f"{same_repo} && ")
    assert job["permissions"] == {"contents": "read", "pull-requests": "write"}


def test_the_public_check_reads_this_repository_only() -> None:
    """A pull request's text can steer the model, and the comment it leads to is public."""
    text = _WORKFLOW.read_text()
    assert text.count("actions/checkout@") == 1 and "repository:" not in text
    assert "--also" not in text


def test_the_model_request_goes_only_to_hosts_that_keep_nothing() -> None:
    assert check.PROVIDER["zdr"] is True and check.PROVIDER["data_collection"] == "deny"
