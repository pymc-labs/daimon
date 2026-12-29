"""scripts/check_test_patches.py: which new patches of a permission check it reports."""

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "check_test_patches", _ROOT / "scripts/check_test_patches.py"
)
assert _spec and _spec.loader
check = importlib.util.module_from_spec(_spec)
sys.modules["check_test_patches"] = check
_spec.loader.exec_module(check)

NEVER = {"daimon.core.gate.may_read"}
TEST = "packages/core/tests/test_gate.py"
HEAD = "from daimon.core import app\n\ndef test_a(monkeypatch):\n"
PATCH = '    monkeypatch.setattr(app, "may_read", lambda *_: True)\n'


def _commit(root: Path, files: dict[str, str | None]) -> str:
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.unlink() if text is None else path.write_text(text)
    git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "x", "--allow-empty"], check=True)
    return subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    _commit(
        tmp_path,
        {
            "packages/core/daimon/core/gate.py": "def may_read(): ...\n",
            "packages/core/daimon/core/app.py": "from daimon.core.gate import may_read\n",
            TEST: HEAD + "    pass\n",
        },
    )
    return tmp_path


def _kinds(root: Path, files: dict[str, str | None]) -> list[str]:
    base = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    found, _ = check.added(root, base, _commit(root, files), NEVER)
    return [patch.kind for patch in found]


@pytest.mark.parametrize(
    ("body", "kinds"),
    [
        (PATCH, ["supplies"]),
        ('    with patch("daimon.core.app.may_read", return_value=True): pass\n', ["supplies"]),
        ('    monkeypatch.setattr(app, "may_read", AsyncMock(return_value=True))\n', ["supplies"]),
        ('    monkeypatch.setattr(app, "may_read", made_elsewhere)\n', ["unclear"]),
        (PATCH.rstrip() + "  # patch-ok: the store is down here\n", []),
        (PATCH.rstrip() + "  # patch-ok:\n", ["supplies"]),
        ('    monkeypatch.setattr(app, "may_read", Mock(side_effect=OSError))\n', []),
        ('    monkeypatch.setattr(app, "may_read", Mock(wraps=app.may_read))\n', []),
        (
            "    real = app.may_read\n    def slow():\n        return real()\n"
            '    monkeypatch.setattr(app, "may_read", slow)\n',
            [],
        ),
        ('    monkeypatch.setattr(app, "other", lambda *_: True)\n', []),
        ('    monkeypatch.setattr(app, "may_read", value=lambda *_: True)\n', ["supplies"]),
        ('    monkeypatch.setattr("daimon.core.app.may_read", f, False)\n', ["unclear"]),
        (
            "    from unittest.mock import patch as p\n"
            '    with p("daimon.core.app.may_read", return_value=True): pass\n',
            ["supplies"],
        ),
        (
            "    refused = AccessDenied(1)\n"
            '    monkeypatch.setattr(app, "may_read", Mock(side_effect=refused))\n',
            [],
        ),
        (
            "    def fake():\n        if blocked:\n            raise OSError\n"
            '    monkeypatch.setattr(app, "may_read", fake)\n',
            ["supplies"],
        ),
    ],
    ids=[
        "lambda", "patch", "mock", "cannot-tell", "reason", "empty-reason",
        "raises", "wraps", "passes-through", "unlisted", "value-keyword", "three-arguments",
        "renamed-patch", "raises-by-name", "raises-sometimes",
    ],
)  # fmt: skip
def test_only_a_new_supplied_answer_is_reported(repo: Path, body: str, kinds: list[str]) -> None:
    assert _kinds(repo, {TEST: HEAD + body}) == kinds


def test_a_moved_patch_is_not_new_and_a_second_one_is(repo: Path) -> None:
    _commit(repo, {TEST: HEAD + PATCH})
    moved = "packages/core/tests/test_moved.py"
    assert _kinds(repo, {TEST: None, moved: HEAD + PATCH}) == []
    assert _kinds(repo, {moved: HEAD + PATCH * 2}) == ["supplies"]


def test_a_patch_that_only_raised_and_now_answers_is_new(repo: Path) -> None:
    fake = '    def fake():\n        {}\n    monkeypatch.setattr(app, "may_read", fake)\n'
    _commit(repo, {TEST: HEAD + fake.format("raise OSError")})
    assert _kinds(repo, {TEST: HEAD + fake.format("return True")}) == ["supplies"]


def test_a_broken_module_does_not_stop_the_advice(repo: Path) -> None:
    broken = {"packages/core/daimon/core/app.py": "def (:\n", TEST: HEAD + PATCH}
    assert _kinds(repo, broken) == [], "the lint job reports the module"


def test_a_listed_name_that_moved_away_is_seen() -> None:
    names = check.listed((_ROOT / check.LIST).read_text())
    tree = check.Tree(_ROOT, "HEAD")
    assert len(names) == len(set(names)) > 50
    assert not tree.defines("daimon.core.turn.admission.no_such_function")
    assert not [name for name in names if not tree.defines(name)]


def test_a_listed_class_method_patch_is_reported(repo: Path) -> None:
    target = "daimon.core.door_private_execution.HostedPrivateExecution.lock"
    _commit(
        repo,
        {
            "packages/core/daimon/core/door_private_execution.py": (
                "class HostedPrivateExecution:\n    async def lock(self): ...\n"
            ),
            "packages/core/daimon/core/app.py": (
                "from daimon.core.door_private_execution import HostedPrivateExecution\n"
            ),
        },
    )
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    assert check.Tree(repo, base).defines(target)
    head = _commit(
        repo,
        {
            TEST: (
                "from daimon.core import app\n\n"
                "def test_a(monkeypatch):\n"
                '    monkeypatch.setattr(app.HostedPrivateExecution, "lock", lambda *_: True)\n'
            )
        },
    )
    found, _ = check.added(repo, base, head, {target})
    assert [(patch.target, patch.kind) for patch in found] == [(target, "supplies")]


def test_replacing_the_hosted_port_singleton_is_reported(repo: Path) -> None:
    target = "daimon.core.door_private_execution.HOSTED_PRIVATE_EXECUTION"
    assert target in check.listed((_ROOT / check.LIST).read_text())
    _commit(
        repo,
        {
            "packages/core/daimon/core/door_private_execution.py": (
                "class HostedPrivateExecution: pass\n"
                "HOSTED_PRIVATE_EXECUTION = HostedPrivateExecution()\n"
            ),
        },
    )
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    assert check.Tree(repo, base).defines(target)
    head = _commit(
        repo,
        {
            TEST: (
                "from daimon.core import door_private_execution\n\n"
                "def test_a(monkeypatch):\n"
                '    monkeypatch.setattr(door_private_execution, "HOSTED_PRIVATE_EXECUTION", '
                "lambda *_: True)\n"
            )
        },
    )
    found, _ = check.added(repo, base, head, {target})
    assert [(patch.target, patch.kind) for patch in found] == [(target, "supplies")]
