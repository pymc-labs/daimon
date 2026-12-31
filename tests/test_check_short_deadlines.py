"""The timing ratchet inventories only unscoped shortenings."""

import itertools
import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/check_short_deadlines.py"
SOURCE = "packages/core/daimon/core/clock.py"
TEST = "packages/core/tests/test_clock.py"
HEADER = "from daimon.core import clock\nfrom unittest.mock import patch\nimport pytest\n"


def run(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), *args],
        text=True,
        capture_output=True,
    )


def write(root: Path, name: str, content: str) -> None:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


def baseline(root: Path) -> list[dict[str, object]]:
    path = root / "scripts/short_deadlines.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    write(tmp_path, SOURCE, "BASE = 10.0\nTIMEOUT_S = BASE + 1.0\n")
    write(
        tmp_path,
        "packages/core/daimon/core/__init__.py",
        "from daimon.core.clock import TIMEOUT_S\n",
    )
    return tmp_path


def test_new_unscoped_shortening_fails_and_baseline_is_keys_only(repo: Path) -> None:
    write(repo, TEST, HEADER + "def test_work(monkeypatch):\n    pass\n")
    assert run(repo, "--write-baseline").returncode == 0
    write(
        repo,
        TEST,
        HEADER + 'def test_work(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert "new unscoped shortening" in run(repo).stdout
    assert run(repo).returncode == 1
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == [
        {"constant": "daimon.core.clock.TIMEOUT_S", "site": 1, "test": f"{TEST}::test_work"}
    ]


@pytest.mark.parametrize(
    "body",
    [
        'monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)',
        'monkeypatch.setattr("daimon.core.clock.TIMEOUT_S", 0.1)',
        'setattr(clock, "TIMEOUT_S", 0.1)',
        'monkeypatch.setattr(target=clock, name="TIMEOUT_S", value=0.1)',
        'monkeypatch.setattr(target="daimon.core.clock.TIMEOUT_S", value=0.1)',
        'patch(target="daimon.core.clock.TIMEOUT_S", new=0.1)',
        'patch.object(clock, attribute="TIMEOUT_S", new=0.1)',
        "patch.multiple(clock, TIMEOUT_S=0.1)",
        "patch.multiple(target=clock, TIMEOUT_S=0.1)",
        "clock.TIMEOUT_S = 0.1",
        'with patch("daimon.core.clock.TIMEOUT_S", 0.1):\n        assert True',
        '@patch("daimon.core.clock.TIMEOUT_S", 0.1)\n    def helper(): pass',
    ],
)
def test_patch_forms_are_found(repo: Path, body: str) -> None:
    write(repo, TEST, HEADER + "def test_work(monkeypatch):\n    " + body + "\n")
    assert run(repo, "--write-baseline").returncode == 0
    assert len(baseline(repo)) == 1


def test_class_attribute_and_reexport_are_resolved(repo: Path) -> None:
    write(repo, SOURCE, "IDLE_CHECK_S = 10.0\nclass Clock:\n    idle_check_s = IDLE_CHECK_S\n")
    write(repo, "packages/core/daimon/core/__init__.py", "from daimon.core.clock import Clock\n")
    write(
        repo,
        TEST,
        "from daimon.core import Clock\ndef test_work(monkeypatch):\n    monkeypatch.setattr(Clock, 'idle_check_s', 0.1)\n",
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo)[0]["constant"] == "daimon.core.clock.Clock.idle_check_s"


@pytest.mark.parametrize(
    "name",
    [
        "LOOKUP_DELAYS_S",
        "RETRY_WAITS_S",
        "CLEANUP_BACKOFF_CAP",
        "_DEBOUNCE_S",
        "_LEASE_FOR",
        "LEASE",
        "POLL_INTERVALS_S",
    ],
)
def test_timing_name_variants_are_found(repo: Path, name: str) -> None:
    write(repo, SOURCE, f"{name} = 10.0\n")
    write(
        repo,
        TEST,
        f"from daimon.core import clock\ndef test_work(monkeypatch):\n    monkeypatch.setattr(clock, '{name}', 0.1)\n",
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert len(baseline(repo)) == 1


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (
            'with patch("daimon.core.clock.TIMEOUT_S", 0.1):\n        assert True\n    assert True',
            0,
        ),
        (
            'with monkeypatch.context() as mp:\n        mp.setattr(clock, "TIMEOUT_S", 0.1)\n    assert True',
            0,
        ),
        (
            'with monkeypatch.context() as mp:\n        monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n    assert True',
            1,
        ),
        (
            'with app.context():\n        monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n    assert True',
            1,
        ),
        ('with patch("daimon.core.clock.TIMEOUT_S", 0.1):\n        yield\n    assert True', 1),
        (
            'with patch("daimon.core.clock.TIMEOUT_S", 0.1):\n        assert True\n    def later():\n        assert True',
            1,
        ),
        ('with patch("daimon.core.clock.TIMEOUT_S", 0.1):\n        assert True', 1),
    ],
)
def test_scope_requires_own_context_and_later_step(repo: Path, body: str, expected: int) -> None:
    write(repo, TEST, HEADER + "def test_work(monkeypatch):\n    " + body + "\n")
    assert run(repo, "--write-baseline").returncode == 0
    assert len(baseline(repo)) == expected


def test_losing_scope_turns_a_site_into_a_new_failure(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER
        + "def test_work(monkeypatch):\n    with monkeypatch.context() as mp:\n"
        + '        mp.setattr(clock, "TIMEOUT_S", 0.1)\n    assert True\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == []
    path = repo / TEST
    path.write_text(path.read_text().replace("mp.setattr", "monkeypatch.setattr"))
    result = run(repo)
    assert result.returncode == 1
    assert "new unscoped shortening" in result.stdout


def test_direction_skips_lengthening_and_saved_original(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER
        + 'def test_work(monkeypatch):\n    original = clock.TIMEOUT_S\n    monkeypatch.setattr(clock, "TIMEOUT_S", 60.0)\n    def restore():\n        monkeypatch.setattr(clock, "TIMEOUT_S", original)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == []


def test_local_numeric_lengthening_is_not_in_baseline(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER
        + 'def test_work(monkeypatch):\n    longer = 60.0\n    monkeypatch.setattr(clock, "TIMEOUT_S", longer)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == []


def test_reassigned_original_is_unknown_direction(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER
        + "def test_work(monkeypatch):\n    original = clock.TIMEOUT_S\n"
        + '    original = unknown()\n    monkeypatch.setattr(clock, "TIMEOUT_S", original)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert len(baseline(repo)) == 1


def test_augmented_assignment_does_not_compare_the_delta_as_the_new_value(repo: Path) -> None:
    write(repo, SOURCE, "TIMEOUT_S = 1.0\n")
    write(repo, TEST, HEADER + "def test_work():\n    clock.TIMEOUT_S -= 20\n")
    assert run(repo, "--write-baseline").returncode == 0
    assert len(baseline(repo)) == 1


def test_nested_helper_rename_keeps_the_test_key(repo: Path) -> None:
    path = repo / TEST
    write(
        repo,
        TEST,
        HEADER
        + "def test_work(monkeypatch):\n"
        + '    def first():\n        monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo)[0]["test"] == f"{TEST}::test_work"
    path.write_text(path.read_text().replace("def first():", "def renamed():"))
    assert run(repo).returncode == 0


def test_unknown_direction_fails_closed_and_non_timing_object_is_ignored(repo: Path) -> None:
    write(repo, SOURCE, "TIMEOUT_S = settings.timeout\nSOURCE_BUDGET = UrlBudget()\n")
    write(
        repo,
        TEST,
        HEADER
        + 'def test_work(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", unknown())\n    monkeypatch.setattr(clock, "SOURCE_BUDGET", other())\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert [row["constant"] for row in baseline(repo)] == ["daimon.core.clock.TIMEOUT_S"]


def test_vanished_rows_are_notes_and_blank_lines_are_ignored(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER + 'def test_work(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    (repo / "scripts/short_deadlines.jsonl").write_text(
        "\n" + (repo / "scripts/short_deadlines.jsonl").read_text() + "\n"
    )
    (repo / TEST).unlink()
    result = run(repo)
    assert result.returncode == 0
    assert "note: vanished baseline site" in result.stdout
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == []


def test_duplicate_baseline_keys_fail(repo: Path) -> None:
    write(
        repo,
        TEST,
        HEADER + 'def test_work(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    text = (repo / "scripts/short_deadlines.jsonl").read_text()
    (repo / "scripts/short_deadlines.jsonl").write_text(text * 2)
    assert "duplicate keys" in run(repo).stdout
    assert run(repo).returncode != 0


def test_git_tree_ignores_ignored_scratch_but_includes_untracked_tests(repo: Path) -> None:
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    write(repo, ".gitignore", "scratch/\n")
    write(
        repo,
        "scratch/test_noise.py",
        HEADER + 'def test_noise(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert run(repo, "--write-baseline").returncode == 0
    assert baseline(repo) == []
    write(
        repo,
        TEST,
        HEADER + 'def test_work(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 0.1)\n',
    )
    assert run(repo).returncode == 1


EDITS = ("scoped", "baselined", "delete", "default", "rename", "regenerate")


def seed_pair(root: Path) -> None:
    write(root, SOURCE, "TIMEOUT_S = 10.0\n")
    write(
        root,
        TEST,
        HEADER
        + 'def test_existing(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 1)\n',
    )
    write(
        root,
        "packages/core/tests/test_named.py",
        HEADER
        + 'def test_named(monkeypatch):\n    short = 2\n    monkeypatch.setattr(clock, "TIMEOUT_S", short)\n',
    )
    assert run(root, "--write-baseline").returncode == 0


def edit_pair(root: Path, edit: str) -> None:
    if edit == "scoped":
        write(
            root,
            "packages/core/tests/test_scoped.py",
            HEADER
            + 'def test_scoped():\n    with patch("daimon.core.clock.TIMEOUT_S", 1):\n        assert True\n    assert True\n',
        )
    elif edit == "baselined":
        write(
            root,
            "packages/core/tests/test_added.py",
            HEADER
            + 'def test_added(monkeypatch):\n    monkeypatch.setattr(clock, "TIMEOUT_S", 1)\n',
        )
        assert run(root, "--write-baseline").returncode == 0
    elif edit == "delete":
        (root / TEST).unlink()
    elif edit == "default":
        write(root, SOURCE, "TIMEOUT_S = 20.0\n")
    elif edit == "rename":
        write(
            root,
            "packages/core/tests/test_named.py",
            HEADER
            + 'def test_named(monkeypatch):\n    limit = 2\n    monkeypatch.setattr(clock, "TIMEOUT_S", limit)\n',
        )
    elif edit == "regenerate":
        assert run(root, "--write-baseline").returncode == 0


@pytest.mark.parametrize("first,second", itertools.combinations(EDITS, 2))
def test_independent_passing_edits_commute(tmp_path: Path, first: str, second: str) -> None:
    for order in ((first, second), (second, first)):
        root = tmp_path / "_".join(order)
        seed_pair(root)
        for edit in order:
            edit_pair(root, edit)
            result = run(root)
            assert result.returncode == 0, (order, edit, result.stdout, result.stderr)


def test_lint_job_and_pre_push_run_the_ratchet() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    steps = workflow["jobs"]["lint"]["steps"]
    assert any(step.get("run") == "python3 scripts/check_short_deadlines.py" for step in steps)
    hooks = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text())
    local = next(repo for repo in hooks["repos"] if repo["repo"] == "local")
    hook = next(hook for hook in local["hooks"] if hook["id"] == "short-deadlines")
    assert hook["entry"] == "python3 scripts/check_short_deadlines.py"
    assert hook["stages"] == ["pre-push"]
    assert hook["pass_filenames"] is False
