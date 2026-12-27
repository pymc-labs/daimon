"""Every GitHub text write has a named finishing path or trusted status source."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[2] / "daimon/core/github_reviews"
TEXT_ARGUMENT = {"post_review": 1, "answer": 1, "reply": 2, "comment": 1, "edit_comment": 1}


def _calls() -> tuple[list[tuple[str, str, str, str]], list[tuple[str, str]]]:
    sends: list[tuple[str, str, str, str]] = []
    say: list[tuple[str, str]] = []
    for path in SOURCE.glob("*.py"):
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
                        sends.append(
                            (
                                self.file_name,
                                self.owner,
                                method,
                                ast.unparse(node.args[TEXT_ARGUMENT[method]]),
                            )
                        )
                    if method == "_say":
                        say.append((self.owner, ast.unparse(node.args[1])))
                self.generic_visit(node)

        Visit(path.name).visit(tree)
    return sends, say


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
            "cast(dict[str, object], primary)",
        ): "ReviewRequest.payload finishes the main review and line comments.",
        (
            "runner.py",
            "_post_saved",
            "post_review",
            "cast(dict[str, object], fallback)",
        ): "ReviewRequest.payload finishes the review without line comments.",
        (
            "runner.py",
            "_post_saved",
            "post_review",
            "unanchored",
        ): "This copies the finished fallback and removes only its commit anchor.",
        (
            "runner.py",
            "_post_saved",
            "reply",
            "body",
        ): "build_answer finishes the saved line-thread reply.",
        (
            "runner.py",
            "_post_saved",
            "edit_comment",
            "body",
        ): "build_answer finishes the saved answer before status edit.",
        (
            "runner.py",
            "_post_saved",
            "answer",
            "body",
        ): "build_answer finishes the saved answer before posting.",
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
    assert Counter(sends) == Counter(allowed_sends.keys())
    assert Counter(say) == Counter(allowed_say.keys())
    assert all(allowed_sends.values()) and all(allowed_say.values())
    assert {"request.payload", "flat.payload"} <= _called_in("runner.py", "_review")
    assert "publish.build_answer" in _called_in("runner.py", "_answer")
    assert "publish.finish_text" in _called_in("runner.py", "_post_saved")
    assert "finish_text" in _called_in("publish.py", "payload")
    assert "finish_text" in _called_in("publish.py", "build_answer")
