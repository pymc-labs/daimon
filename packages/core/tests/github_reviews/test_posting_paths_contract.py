"""Every GitHub text write has a named finishing path or trusted status source."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest

SOURCE = Path(__file__).resolve().parents[2] / "daimon/core/github_reviews"
TEXT_ARGUMENT = {
    "post_review": (1, "payload"),
    "answer": (1, "body"),
    "reply": (2, "body"),
    "comment": (1, "body"),
    "edit_comment": (1, "body"),
}


def _argument(call: ast.Call, index: int, keyword: str) -> str:
    if len(call.args) > index:
        return ast.unparse(call.args[index])
    value = next((item.value for item in call.keywords if item.arg == keyword), None)
    return ast.unparse(value) if value is not None else "<missing>"


def _calls(source: Path = SOURCE) -> tuple[list[tuple[str, str, str, str]], list[tuple[str, str]]]:
    sends: list[tuple[str, str, str, str]] = []
    say: list[tuple[str, str]] = []
    for path in sorted(source.rglob("*.py")):
        tree = ast.parse(path.read_text())

        class Visit(ast.NodeVisitor):
            owner = ""

            def __init__(self, file_name: str) -> None:
                self.file_name = file_name

            def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
                previous, self.owner = self.owner, node.name
                self.generic_visit(node)
                self.owner = previous

            visit_AsyncFunctionDef = visit_FunctionDef

            def visit_Call(self, node: ast.Call) -> None:
                if isinstance(node.func, ast.Attribute):
                    method = node.func.attr
                    if method in TEXT_ARGUMENT:
                        index, keyword = TEXT_ARGUMENT[method]
                        sends.append(
                            (
                                self.file_name,
                                self.owner,
                                method,
                                _argument(node, index, keyword),
                            )
                        )
                    if method == "_say":
                        say.append((self.owner, _argument(node, 1, "text")))
                self.generic_visit(node)

        Visit(path.relative_to(source).as_posix()).visit(tree)
    return sends, say


def _require_known(
    found: Sequence[tuple[str, ...]], allowed: Mapping[tuple[str, ...], str], kind: str
) -> None:
    extra = Counter(found) - Counter(allowed.keys())
    absent = Counter(allowed.keys()) - Counter(found)
    assert not extra and not absent, (
        f"{kind}: unreviewed {list(extra.elements())}; absent {list(absent.elements())}"
    )


def _called_in(file: str, owner: str) -> set[str]:
    tree = ast.parse((SOURCE / file).read_text())
    function = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == owner
    )
    return {ast.unparse(node.func) for node in ast.walk(function) if isinstance(node, ast.Call)}


def test_every_posted_text_has_a_finishing_or_trusted_status_path() -> None:
    sends, say = _calls()
    allowed_sends: dict[tuple[str, str, str, str], str] = {
        (
            "runner.py",
            "_post_saved",
            "post_review",
            "checked_review(cast(dict[str, object], primary))",
        ): "The saved review and line comments are rendered again after database read.",
        (
            "runner.py",
            "_post_saved",
            "post_review",
            "checked_review(cast(dict[str, object], fallback))",
        ): "The saved fallback review is rendered again after database read.",
        (
            "runner.py",
            "_post_saved",
            "post_review",
            "unanchored",
        ): "This copies the checked fallback and removes only its commit anchor.",
        (
            "runner.py",
            "_post_saved",
            "reply",
            "body",
        ): "checked_body verifies the saved line-thread reply after database read.",
        (
            "runner.py",
            "_post_saved",
            "edit_comment",
            "body",
        ): "checked_body verifies the saved answer before status edit.",
        (
            "runner.py",
            "_post_saved",
            "answer",
            "body",
        ): "checked_body verifies the saved answer before posting.",
        (
            "runner.py",
            "_post_saved",
            "edit_comment",
            "text",
        ): "finish_text finishes the saved notice before status edit.",
        (
            "runner.py",
            "_post_saved",
            "answer",
            "text",
        ): "finish_text finishes the saved notice before posting.",
        (
            "runner.py",
            "_say",
            "edit_comment",
            "text",
        ): "The trusted status template is checked by the _say caller list below.",
        (
            "runner.py",
            "_say",
            "comment",
            "text",
        ): "The trusted status template is checked by the _say caller list below.",
    }
    allowed_say: dict[tuple[str, str], str] = {
        ("sweep", "_failed(ask)"): "Fixed failure words use only review or answer from ask.kind.",
        (
            "_deliver",
            "f'Done: [the review of `{sha}`]({url}).'",
        ): "Fixed words use a commit id and result link from GitHub.",
        ("_broke", "_WAITING"): "The waiting sentence is a constant.",
        (
            "_working",
            "text",
        ): "Fixed words use ask.kind, GitHub's commit id, and the operator's app name.",
        (
            "_work",
            "f'No {what}: this repository or change is too large for me.'",
        ): "Fixed words use only review or answer from ask.kind.",
        (
            "_work",
            "f'No {what}: the pull request changed while I read it. Ask again when it settles.'",
        ): "Fixed words use only review or answer from ask.kind.",
    }
    _require_known(sends, allowed_sends, "GitHub text sends")
    _require_known(say, allowed_say, "trusted status callers")
    assert all(allowed_sends.values()) and all(allowed_say.values())
    assert {"request.payload", "flat.payload"} <= _called_in("runner.py", "_review")
    assert "publish.build_answer" in _called_in("runner.py", "_answer")
    assert "publish.finish_text" in _called_in("runner.py", "_post_saved")
    assert "publish.safe_rendered" in _called_in("runner.py", "_post_saved")
    assert "finish_text" in _called_in("publish.py", "payload")
    assert "finish_text" in _called_in("publish.py", "build_answer")


def test_nested_keyword_send_is_named_in_contract_failure(tmp_path: Path) -> None:
    nested = tmp_path / "nested"
    nested.mkdir()
    (nested / "mod.py").write_text(
        "async def probe(client, number, raw_text):\n"
        "    await client.comment(number, body=raw_text)\n"
    )
    sends, _ = _calls(tmp_path)
    assert sends == [("nested/mod.py", "probe", "comment", "raw_text")]
    with pytest.raises(AssertionError, match=r"nested/mod\.py.*comment"):
        _require_known(sends, {}, "GitHub text sends")
