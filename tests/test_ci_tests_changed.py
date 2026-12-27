"""scripts/ci/tests_changed.py: what a pull request did to the tests that were there before it."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = _ROOT / "scripts/ci/tests_changed.py"

_PRODUCT = '''"""This module says what to turn off."""

HELD = "It can ask people questions. " "Turn off its questions, or move it."
GONE = "Pick another channel first."


def held(kind):
    return HELD if kind == "ask" else GONE
'''
_BEFORE = {
    "app/words.py": _PRODUCT,
    "tests/test_words.py": """from app.words import held


def test_a_held_step_says_what_to_turn_off():
    assert "Turn off its questions" in held("ask")
    assert "what to turn off" not in held("ask")


def test_other_kinds_are_told_to_pick():
    assert held("other")
    assert held("other") == "Pick another channel first."


class TestNames:
    def test_the_old_name(self):
        words = held("ask").split()
        assert words[0] == "It"
        assert len(words) > 5


def test_removed_with_its_rule():
    assert held("ask") == "an older answer"
""",
    "tests/old/nested/test_gone.py": """def test_one():
    assert True


def test_two():
    raise ValueError("the old rule")
""",
}
_AFTER = {
    "app/words.py": _PRODUCT.replace("Pick another channel first.", "Choose another channel."),
    "tests/test_words.py": """import pytest

from app.words import held


@pytest.mark.skip
def test_other_kinds_are_told_to_pick():
    assert held("other")


class TestNames:
    def test_the_new_name(self):
        words = held("ask").split()
        assert words[0] == "It"
        assert len(words) > 5
""",
}


def _git(repo: Path, *args: str) -> str:
    who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
    return subprocess.run(
        ["git", *who, *args], cwd=repo, check=True, capture_output=True, text=True
    ).stdout


def _repo(tmp_path: Path, before: dict[str, str], after: dict[str, str]) -> Path:
    _git(tmp_path, "init", "-q")
    for files in (before, after):
        for folder in ("app", "tests"):
            shutil.rmtree(tmp_path / folder, ignore_errors=True)
        for path, text in {**files, "scripts/ci/tests_changed.py": _SCRIPT.read_text()}.items():
            (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / path).write_text(text)
        _git(tmp_path, "add", "-A")
        _git(tmp_path, "commit", "-q", "-m", "change")
    return tmp_path


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository whose last commit changed its tests."""
    return _repo(tmp_path, _BEFORE, _AFTER)


def _invoke(repo: Path, step: str, said: str = "") -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "PR_BODY": said,
        "GITHUB_OUTPUT": str(repo / ".git/output"),
        "GITHUB_STEP_SUMMARY": str(repo / ".git/summary"),
        "TESTS_CHANGED_WORKERS": "0",
    }
    rows = repo / ".git/rows.json"
    command = [sys.executable, "scripts/ci/tests_changed.py", step, "--rows", str(rows)]
    return subprocess.run(command, cwd=repo, env=env, capture_output=True, text=True)


def _step(repo: Path, step: str, said: str = "") -> list[dict[str, Any]]:
    done = _invoke(repo, step, said)
    assert done.returncode == 0, done.stderr
    return json.loads((repo / ".git/rows.json").read_text())


def test_each_loss_has_a_row_and_a_rename_has_none(repo: Path) -> None:
    rows = _step(
        repo,
        "list",
        said="The checks changed in test_removed_with_its_rule and "
        "test_other_kinds_are_told_to_pick.",
    )
    seen = [
        (r.get("sentence") or r.get("skipped_test") or r.get("tests"), r["what"], r["named"])
        for r in rows
    ]
    assert seen == [
        # The product joins it to another text. The sentence the change took out has no row.
        ("Turn off its questions", "still in the product, in no test", False),
        (["test_one", "test_two"], "file deleted, with 2 tests", False),
        (["test_a_held_step_says_what_to_turn_off"], "removed", False),
        (["test_removed_with_its_rule"], "removed", True),
        ("test_other_kinds_are_told_to_pick", "1 new skip or xfail", True),
        (["test_other_kinds_are_told_to_pick"], "2 checks, now 1", True),
    ]
    assert [bool(row.get("blocks")) for row in rows] == [False, True, True, True, True, False]
    assert (repo / ".git/output").read_text() == "old-tests=true\n"


def test_the_old_versions_run_on_the_new_code_and_leave_no_trace(repo: Path) -> None:
    _step(repo, "list")
    unrelated = _AFTER["app/words.py"] + "\n# Local work\n"
    (repo / "app/words.py").write_text(unrelated)
    results = {row["tests"][0]: row["result"] for row in _step(repo, "run") if row.get("tests")}
    assert results["test_a_held_step_says_what_to_turn_off"] == "still passes"
    assert results["test_removed_with_its_rule"].startswith("fails: AssertionError")
    assert "1: still passes" in results["test_one"] and "the old rule" in results["test_one"]
    assert results["test_other_kinds_are_told_to_pick"].startswith("fails: ")
    status = _git(repo, "status", "--porcelain", "--untracked-files=all", "--", "tests")
    assert not [line for line in status.splitlines() if not line.endswith(".pyc")]
    assert (repo / "app/words.py").read_text() == unrelated
    assert not (repo / "tests/old").exists()

    _step(repo, "show")
    summary = (repo / ".git/summary").read_text()
    row = "| `test_a_held_step_says_what_to_turn_off` in `tests/test_words.py` | removed |"
    assert f"{row} still passes | **no** |" in summary


def test_a_file_that_no_longer_loads_says_so(repo: Path) -> None:
    (repo / "app/words.py").rename(repo / "app/speech.py")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "--amend", "-m", "x")
    _step(repo, "list")
    [row] = [r for r in _step(repo, "run") if r.get("tests") == ["test_removed_with_its_rule"]]
    assert row["result"].startswith("the old file does not load: ModuleNotFoundError")


@pytest.mark.parametrize("kind", ["unstaged", "staged", "untracked"])
def test_run_refuses_to_replace_a_test_with_local_edits(repo: Path, kind: str) -> None:
    _step(repo, "list")
    path = "tests/old/nested/test_gone.py" if kind == "untracked" else "tests/test_words.py"
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    edited = "def test_local_edit():\n    assert True\n"
    (repo / path).write_text(edited)
    if kind == "staged":
        _git(repo, "add", "--", path)
    status = _git(repo, "status", "--porcelain", "--untracked-files=all")
    done = _invoke(repo, "run")
    assert done.returncode != 0
    assert path in done.stderr
    assert (repo / path).read_text() == edited
    assert _git(repo, "status", "--porcelain", "--untracked-files=all") == status


def test_deleting_a_file_whose_tests_all_moved_has_no_row(tmp_path: Path) -> None:
    moved = "def test_moved():\n    assert {1, 2} == {2, 1}\n"
    kept = "def test_kept():\n    assert sorted([2, 1]) == [1, 2]\n"
    repo = _repo(
        tmp_path,
        {"tests/test_old.py": moved, "tests/test_other.py": kept},
        {"tests/test_other.py": kept + "\n\n" + moved},
    )
    assert _step(repo, "list") == []


def test_a_rename_and_an_add_at_the_old_path_keep_their_own_tests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old = "tests/test_old.py"
    new = "tests/test_new.py"
    fewer = "def test_fewer():\n    assert len({1, 2}) == 2\n"
    moved = "def test_moved():\n    assert sorted([2, 1]) == [1, 2]\n"
    repo = _repo(
        tmp_path,
        {old: fewer + "    assert 1 in {1, 2}\n\n\n" + moved},
        {
            new: fewer,
            old: moved,
        },
    )
    # Feed the exact rename and add records. The real Git serves both trees.
    git = shutil.which("git")
    assert git is not None
    wrapper = repo / ".git/git"
    wrapper.write_text(
        "#!/bin/sh\n"
        f"if [ \"$1\" = diff ]; then printf '%s\\0' R90 {old} {new} A {old}; "
        'else exec "$REPORT_REAL_GIT" "$@"; fi\n'
    )
    wrapper.chmod(0o755)
    monkeypatch.setenv("REPORT_REAL_GIT", git)
    monkeypatch.setenv("PATH", f"{wrapper.parent}{os.pathsep}{os.environ['PATH']}")

    [row] = _step(repo, "list")
    assert (row["tests"], row["what"], row["at"]) == (["test_fewer"], "2 checks, now 1", new)


@pytest.mark.parametrize("moved", [False, True], ids=["removed", "weakened"])
def test_tests_moved_into_a_helper_leave_the_helper_alone(tmp_path: Path, moved: bool) -> None:
    body = """def check():
    return [1, 2, 3] == sorted([3, 2, 1])


WORDS = 'The helper keeps the comparison and these constants after the test moves.'
"""
    test = "\n\ndef test_check():\n    assert check()\n"
    old = "tests/test_help.py"
    helper = "tests/help.py"
    after = {helper: body}
    if moved:
        after["tests/test_other.py"] = "from help import check\n" + test
        test += "    assert sorted([3, 2, 1]) == [1, 2, 3]\n"
    repo = _repo(tmp_path, {old: body + test}, after)
    changes = _git(repo, "diff", "--name-status", "-M50%", "HEAD^", "HEAD")
    assert f"\t{old}\t{helper}" in changes, changes
    _step(repo, "list")
    [row] = _step(repo, "run")
    if moved:
        assert row["what"] == "2 checks, now 1", row
    assert (row["at"], row["result"]) == ("tests/test_help.py", "still passes"), row
    assert (repo / "tests/help.py").read_text() == body, "the helper keeps its own text"


@pytest.mark.parametrize(
    ("before", "after", "name"),
    [
        (
            "class TestNames:\n    def test_check(self):\n        assert True\n",
            "class _TestNames:\n    def test_check(self):\n        assert True\n",
            "TestNames::test_check",
        ),
        (
            "class TestOuter:\n    class TestInner:\n"
            "        def test_check(self):\n            assert True\n",
            "class TestOuter:\n    class Helper:\n"
            "        def test_check(self):\n            assert True\n",
            "TestOuter::TestInner::test_check",
        ),
        (
            "class TestNames:\n    def test_check(self):\n        assert True\n",
            "class TestNames:\n    def __init__(self):\n        pass\n"
            "    def test_check(self):\n        assert True\n",
            "TestNames::test_check",
        ),
        (
            "class TestNames:\n    def test_check(self):\n        assert True\n",
            "class TestNames:\n    __test__ = False\n"
            "    def test_check(self):\n        assert True\n",
            "TestNames::test_check",
        ),
        (
            "def test_check():\n    assert True\n",
            "def test_check():\n    assert True\n\n__test__ = False\n",
            "test_check",
        ),
        (
            "def test_check():\n    assert True\n",
            "@pytest.fixture\ndef test_check():\n    assert True\n",
            "test_check",
        ),
        (
            "class TestNames:\n    async def test_check(self):\n        assert True\n",
            "class TestNames:\n    @fixture()\n    async def test_check(self):\n"
            "        assert True\n",
            "TestNames::test_check",
        ),
    ],
    ids=[
        "class-renamed",
        "nested-class-renamed",
        "constructor",
        "class-disabled",
        "module-disabled",
        "fixture",
        "class-fixture",
    ],
)
def test_a_test_that_pytest_stops_collecting_is_removed(
    tmp_path: Path, before: str, after: str, name: str
) -> None:
    path = "tests/test_names.py"
    repo = _repo(tmp_path, {path: before}, {path: after})

    [row] = _step(repo, "list")
    assert (row["tests"], row["what"]) == ([name], "removed"), row


@pytest.mark.parametrize(
    ("before", "after", "name", "count"),
    [
        (
            "@pytest.mark.skip\ndef test_previous():\n    pass\ndef test_current():\n    pass\n",
            "def test_previous():\n    pass\n@pytest.mark.skip\ndef test_current():\n    pass\n",
            "test_current",
            1,
        ),
        (
            "class TestChecks:\n    def test_current(self):\n        pass\n",
            "@pytest.mark.skipif(True, reason='disabled')\n"
            "class TestChecks:\n    def test_current(self):\n        pass\n",
            "TestChecks::test_current",
            1,
        ),
        (
            "def test_current():\n    pass\n",
            "pytestmark = [pytest.mark.xfail(reason='disabled')]\ndef test_current():\n    pass\n",
            "test_current",
            1,
        ),
        (
            "def test_current():\n    pass\n",
            "# pytest.skip('comment only')\ndef test_current():\n    pytest.xfail('disabled')\n",
            "test_current",
            1,
        ),
        (
            "def test_current(value):\n    pass\n",
            "@pytest.mark.parametrize('value', [pytest.param(1, marks=[pytest.mark.skip, "
            "pytest.mark.skipif(True, reason='disabled'), pytest.mark.xfail()])])\n"
            "def test_current(value):\n    pass\n",
            "test_current",
            3,
        ),
        (
            "class TestChecks:\n    def test_current(self, value):\n        pass\n",
            "@pytest.mark.parametrize('value', [pytest.param(1, marks=pytest.mark.xfail)])\n"
            "class TestChecks:\n    def test_current(self, value):\n        pass\n",
            "TestChecks::test_current",
            1,
        ),
        (
            "def test_current():\n    pass\n",
            "if unavailable:\n    pytest.skip('disabled', allow_module_level=True)\n"
            "pytest.skip('no module flag')\ndef helper():\n    pytest.importorskip('elsewhere')\n"
            "class Helper:\n    pytest.importorskip('dependency')\n"
            "def test_current():\n    pass\n",
            "test_current",
            2,
        ),
        (
            "def test_current():\n    pass\n",
            "try:\n    dependency = pytest.importorskip('dependency')\n"
            "finally:\n    pass\ndef test_current():\n    pass\n",
            "test_current",
            1,
        ),
        (
            "class TestChecks:\n    value = 1\ndef test_other():\n    pass\n",
            "class TestChecks:\n    with scope():\n        pytest.importorskip('dependency')\n"
            "def test_other():\n    pass\n",
            "test_other",
            1,
        ),
        (
            "def helper():\n    pass\ndef test_current():\n    pass\n",
            "@wrap(pytest.importorskip('dependency'))\ndef helper():\n    pass\n"
            "def test_current():\n    pass\n",
            "test_current",
            1,
        ),
        (
            "def test_current():\n    pass\n",
            "def test_current():\n    def check():\n        pytest.skip('disabled')\n    check()\n",
            "test_current",
            1,
        ),
        (
            "def test_current():\n    pass\n",
            "def test_current():\n    pytest.importorskip('dependency')\n",
            "test_current",
            1,
        ),
        (
            "def test_current():\n    pass\ndef test_other():\n    pass\n",
            "@pytest.mark.opt_in\ndef test_current():\n    pass\n"
            "@pytest.mark.regular\ndef test_other():\n    pass\n",
            "test_current",
            1,
        ),
    ],
    ids=[
        "swapped-decorator",
        "class-decorator",
        "module-marker",
        "runtime-call",
        "param-marks",
        "class-param-mark",
        "module-skip",
        "module-importorskip",
        "class-importorskip",
        "decorator-importorskip",
        "local-helper",
        "test-importorskip",
        "deselected-mark",
    ],
)
def test_a_new_skip_names_the_affected_test(
    tmp_path: Path, before: str, after: str, name: str, count: int
) -> None:
    path = "tests/test_skips.py"
    settings = {"pyproject.toml": "[tool.pytest.ini_options]\naddopts = \"-m 'not opt_in'\"\n"}
    repo = _repo(
        tmp_path,
        {**settings, path: "import pytest\n" + before},
        {**settings, path: "import pytest\n" + after},
    )

    _step(repo, "list", said=f"The PR explains {name}.")
    summary = _invoke(repo, "show").stdout
    expected = f"| `{name}` in `{path}` | {count} new skip or xfail |  | yes |"
    assert expected in summary, summary
    assert summary.count("new skip or xfail |") == 1, summary


def test_a_lost_sentence_can_cross_two_literals_on_one_line(tmp_path: Path) -> None:
    path = "tests/test_words.py"
    product = "app/words.py"
    words = 'WORDS = "Turn off " "its questions, or move it."\n'
    checked = 'def test_words():\n    assert "Turn off its questions" in WORDS\n'
    repo = _repo(tmp_path, {path: checked, product: words}, {product: words})

    sentences = [row["sentence"] for row in _step(repo, "list") if "sentence" in row]
    assert sentences == ["Turn off its questions"], sentences


def test_unrelated_filler_only_test_names_do_not_match(tmp_path: Path) -> None:
    path = "tests/test_words.py"
    before = "def test_a():\n    assert numbers == [1, 2]\n"
    after = "def test_the():\n    assert words == ['yes', 'no']\n"
    repo = _repo(tmp_path, {path: before}, {path: after})

    [row] = _step(repo, "list")
    assert (row["tests"], row["what"]) == (["test_a"], "removed"), row


def test_show_escapes_the_filename_when_the_test_is_the_subject(tmp_path: Path) -> None:
    path = "tests/test_words|`.py"
    repo = _repo(
        tmp_path,
        {path: "def test_removed():\n    assert 1 in {1, 2}\n"},
        {path: "# Test removed\n"},
    )
    _step(repo, "list")
    _step(repo, "show")
    summary = (repo / ".git/summary").read_text()
    assert "| `test_removed` in `tests/test_words/'.py` | removed |" in summary


def test_summary_job_is_advisory_and_reads_pr_text_from_environment() -> None:
    jobs = yaml.safe_load((_ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    job = jobs["tests-changed"]
    assert job["continue-on-error"] is True
    assert job["if"] == "github.event_name == 'pull_request'"
    for name, other in jobs.items():
        if name != "tests-changed":
            needs = other.get("needs", [])
            assert "tests-changed" not in ([needs] if isinstance(needs, str) else needs)
    [listing] = [step for step in job["steps"] if step.get("id") == "list"]
    assert listing["env"]["PR_BODY"] == "${{ github.event.pull_request.body }}"
    for step in job["steps"]:
        assert "github.event.pull_request.body" not in step.get("run", "")
