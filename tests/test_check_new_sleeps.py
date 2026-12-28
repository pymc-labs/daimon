"""The new test timing guard checks additions without blocking existing lines."""

import os
import random
import subprocess
import sys
from functools import cache
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/check_new_sleeps.py"
TEST = "packages/core/tests/test_clock.py"
HEADER = "import asyncio\nimport anyio\nimport time\nasync def test_clock():\n"


def commit(repo: Path, files: dict[str, str | None]) -> str:
    for name, body in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if body is None:
            path.unlink()
        else:
            path.write_text(body)
    git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "test", "--allow-empty"], check=True)
    return subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    commit(tmp_path, {TEST: HEADER + "    pass\n"})
    return tmp_path


def check(
    repo: Path, base: str | None, *, blocking: bool = False, github: bool = False
) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, str(SCRIPT)]
    if base:
        command.extend(["--base", base])
    if blocking:
        command.append("--blocking")
    env = {**os.environ, "GITHUB_ACTIONS": "true" if github else "false"}
    return subprocess.run(command, cwd=repo, capture_output=True, text=True, env=env)


@pytest.mark.parametrize(
    ("line", "flagged"),
    [
        ("    await asyncio.sleep(0.05)\n", True),
        ("    time.sleep(1)\n", True),
        ("    await anyio.sleep(0.1)\n", True),
        ("    async with asyncio.timeout(4): pass\n", True),
        ("    await asyncio.wait_for(work(), 5)\n", True),
        ("    await asyncio.wait(tasks, timeout=5)\n", True),
        ("    with anyio.fail_after(4): pass\n", True),
        ("    with anyio.move_on_after(0.5): pass\n", True),
        ("    await asyncio.sleep(delay=seconds)\n", True),
        ("    await anyio.sleep(seconds=seconds)\n", True),
        ("    time.sleep(seconds)\n", True),
        ("    async with asyncio.timeout(60): pass\n", False),
        ("    await asyncio.sleep(0)\n", False),
        ("    await asyncio.sleep(delay=0)\n", False),
        ("    await anyio.sleep(0)\n", False),
        ("    await anyio.sleep(seconds=0)\n", False),
        ("    time.sleep(0)\n", False),
        ("    async with asyncio.timeout(0): pass\n", False),
        ("    await asyncio.wait_for(work(), -1)\n", False),
        ("    work(timeout=0, timeout_s=2)\n", False),
        ("    TimeoutExpired('run', timeout=2)\n", False),
        ("    work(timeout=10, timeout_s=60)\n", False),
        ("    await asyncio.sleep(0.05)  # sleep-ok: models a slow service\n", False),
        ("    await asyncio.sleep(0.05)  # sleep-ok:\n", True),
    ],
)
def test_added_test_line(repo: Path, line: str, flagged: bool) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + line})
    result = check(repo, base)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (f"{TEST}:5:" in result.stdout) == flagged
    if flagged:
        assert "hang_limit" in result.stdout
    blocking = check(repo, base, blocking=True)
    assert blocking.returncode == int(flagged), blocking.stdout + blocking.stderr


def test_moved_line_and_rename_are_not_new(repo: Path) -> None:
    line = "    time.sleep(1)\n"
    commit(repo, {TEST: HEADER + line + "    pass\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    moved = "packages/mux/tests/test_clock.py"
    commit(repo, {TEST: None, moved: HEADER + "    pass\n" + line})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "body",
    [
        "    await asyncio.sleep(  # sleep-ok: service timing\n        0.05\n    )\n",
        "    await asyncio.sleep(\n        0.05,  # sleep-ok: service timing\n    )\n",
        "    await asyncio.sleep(\n        0.05\n    )  # sleep-ok: service timing\n",
    ],
)
def test_multiline_opt_out_anywhere_in_call(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "0 finding(s)" in result.stdout


@pytest.mark.parametrize("multiline", [False, True])
def test_existing_wait_opt_out_does_not_hide_new_wait(repo: Path, multiline: bool) -> None:
    original = (
        "    await asyncio.wait_for(\n        work(x=1),\n        5,\n    )\n"
        if multiline
        else "    await asyncio.wait_for(work(x=1), 5)\n"
    )
    commit(repo, {TEST: HEADER + original})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    opted = (
        original.replace("        5,\n", "        5,  # sleep-ok: legacy\n")
        if multiline
        else original.rstrip("\n") + "  # sleep-ok: legacy\n"
    )
    new = HEADER + opted + "    await asyncio.wait_for(brand_new(), 5)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:{9 if multiline else 6}:" in result.stdout


def test_removed_opt_out_comment_reports_wait(repo: Path) -> None:
    plain = "    await asyncio.wait_for(work(x=1), 5)\n"
    commit(repo, {TEST: HEADER + plain.rstrip("\n") + "  # sleep-ok: legacy\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + plain})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:5:" in result.stdout


def test_new_opted_out_wait_does_not_take_edited_wait_credit(repo: Path) -> None:
    old = HEADER + "    await asyncio.wait_for(work(x=1), 5)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        HEADER
        + "    await asyncio.wait_for(work(x=2), 5)\n"
        + "    await asyncio.wait_for(other(), 5)  # sleep-ok: deliberate timing\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_brand_new_opted_out_wait_is_quiet(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {TEST: HEADER + "    await asyncio.wait_for(other(), 5)  # sleep-ok: deliberate timing\n"},
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("destination", ["function", "file"])
def test_new_opted_out_wait_cannot_take_moved_wait_credit(repo: Path, destination: str) -> None:
    other = "packages/core/tests/test_other_clock.py"
    original = "    await asyncio.wait_for(a(), 5)\n"
    commit(repo, {TEST: HEADER + original})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    opted = "    await asyncio.wait_for(brand_new(), 5)  # sleep-ok: legacy\n"
    moved = "import asyncio\nasync def test_other():\n" + original
    if destination == "function":
        commit(
            repo,
            {
                TEST: HEADER
                + opted
                + "async def test_other():\n    if True:\n        await asyncio.wait_for(a(), 5)\n"
            },
        )
    else:
        commit(repo, {TEST: HEADER + opted, other: moved})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_opted_out_duplicate_cannot_relay_credit_to_new_wait(repo: Path) -> None:
    wait = "    await asyncio.wait_for(a(), 5)\n"
    old = "import asyncio\nasync def test_a():\n" + wait + "async def test_b():\n" + wait
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_a():\n"
        "    await asyncio.wait_for(a(), 5)  # sleep-ok: legacy\n"
        "    await asyncio.wait_for(brand_new(), 5)\n"
        "async def test_b():\n    pass\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:4:" in result.stdout


@pytest.mark.parametrize("plain_first", [False, True])
def test_existing_opted_out_wait_keeps_its_own_credit_when_reindented(
    repo: Path, plain_first: bool
) -> None:
    other = "packages/core/tests/test_other_clock.py"
    opted = "    time.sleep(1)  # sleep-ok: deliberate\n"
    plain = "    time.sleep(1)\n"
    old = HEADER + (plain + opted if plain_first else opted + plain)
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = HEADER + "    if True:\n        time.sleep(1)  # sleep-ok: deliberate\n"
    commit(repo, {TEST: new, other: HEADER + "    time.sleep(1)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("plain_first", [False, True])
def test_existing_opted_out_wait_does_not_take_plain_edit_credit(
    repo: Path, plain_first: bool
) -> None:
    opted = "    await asyncio.wait_for(a(), 5)  # sleep-ok: deliberate\n"
    plain = "    await asyncio.wait_for(a(), 5)\n"
    old = HEADER + (plain + opted if plain_first else opted + plain)
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        HEADER
        + "    if True:\n        await asyncio.wait_for(a(), 5)  # sleep-ok: deliberate\n"
        + "    if True:\n        await asyncio.wait_for(b(), 5)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("reindent", [False, True])
def test_rank_zero_pair_stays_with_multiline_wait(repo: Path, reindent: bool) -> None:
    old_wait = (
        "    await asyncio.wait_for(\n        a(),\n        # old comment\n        5,\n    )\n"
    )
    old = (
        "import asyncio\nasync def test_a():\n"
        + old_wait
        + "async def test_b():\n    await asyncio.wait_for(a(), 5)\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    kept = old_wait.replace("        # old comment\n", "")
    if reindent:
        kept = "    if True:\n" + "".join("    " + line for line in kept.splitlines(keepends=True))
    new = (
        "import asyncio\nasync def test_a():\n"
        + kept
        + "    await asyncio.wait_for(brand_new(), 5)\n"
        + "async def test_b():\n    pass\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:{8 if reindent else 7}:" in result.stdout


@pytest.mark.parametrize("inside", ["        # old comment\n", "\n"])
def test_deleted_line_inside_wait_names_duplicate_added_above(repo: Path, inside: str) -> None:
    wait = "    await asyncio.wait_for(\n        work(),\n        5,\n    )\n"
    commit(repo, {TEST: HEADER + wait.replace("        5,\n", inside + "        5,\n")})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    await asyncio.wait_for(work(), 5)\n" + wait})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:5:" in result.stdout


@pytest.mark.parametrize(
    "body",
    [
        "from asyncio import sleep\nasync def test_clock():\n    await sleep(0.1)\n",
        "import asyncio as aio\nasync def test_clock():\n    await aio.sleep(0.1)\n",
        "from time import sleep\ndef test_clock():\n    sleep(0.1)\n",
        "from anyio import move_on_after\ndef test_clock():\n    with move_on_after(1): pass\n",
        "from daimon.testing.eventually import eventually\nasync def test_clock():\n    await eventually(work, seconds=0.5)\n",
    ],
)
def test_resolved_imports(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_existing_call_can_be_rewrapped(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    await asyncio.sleep(0.05)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    await asyncio.sleep(\n        0.05\n    )\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_changed_call_is_new(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    time.sleep(1)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    time.sleep(2)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_changed_work_argument_keeps_existing_wait(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    await asyncio.wait_for(work(a=1), 3)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    await asyncio.wait_for(work(b=1), 3)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_multiline_changed_argument_keeps_existing_wait(repo: Path) -> None:
    old = HEADER + "    await asyncio.wait_for(\n        work(a=1),\n        5,\n    )\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: old.replace("work(a=1)", "work(b=1)")})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("inserted", ["        # keep waiting\n", "\n"])
def test_inserted_line_inside_multiline_wait_is_not_new(repo: Path, inserted: str) -> None:
    old = HEADER + "    await asyncio.wait_for(\n        work(a=1),\n        5,\n    )\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: old.replace("        work(a=1),\n", "        work(a=1),\n" + inserted)})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_inserted_work_argument_inside_multiline_wait_keeps_limit(repo: Path) -> None:
    old = (
        HEADER
        + "    await asyncio.wait_for(\n        work(\n            a=1,\n        ),\n        5,\n    )\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: old.replace("            a=1,\n", "            a=1,\n            b=2,\n")})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_deleted_comment_inside_wait_does_not_pay_new_wait_elsewhere(repo: Path) -> None:
    other = "packages/core/tests/test_other_clock.py"
    wait = "    await asyncio.wait_for(\n        work(a=1),\n        5,\n    )\n"
    old = HEADER + wait.replace("        5,\n", "        # old comment\n        5,\n")
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + wait, other: HEADER + wait})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_deleted_argument_inside_wait_does_not_pay_new_wait(repo: Path) -> None:
    old = (
        HEADER + "    await asyncio.wait_for(\n        work(\n            a=1,\n"
        "            b=2,\n        ),\n        5,\n    )\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = old.replace("            b=2,\n", "") + "    await asyncio.wait_for(brand_new(), 5)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:11:" in result.stdout


def test_deleted_and_changed_multiline_limits_are_new(repo: Path) -> None:
    other = "packages/core/tests/test_other_clock.py"
    deleted = (
        HEADER
        + "    await asyncio.wait_for(\n        work(),\n        timeout=(\n            -\n            5\n        ),\n    )\n"
    )
    changed = HEADER + "    await asyncio.wait_for(\n        other_work(),\n        5,\n    )\n"
    commit(repo, {TEST: deleted, other: changed})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {
            TEST: deleted.replace("            -\n", ""),
            other: changed.replace("        5,\n", "        6,\n"),
        },
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "2 finding(s)" in result.stdout
    assert f"{TEST}:5:" in result.stdout
    assert f"{other}:7:" in result.stdout


def test_changed_wait_limit_is_new(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    await asyncio.wait_for(work(a=1), 3)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    await asyncio.wait_for(work(b=1), 4)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


def test_reindented_existing_wait_is_not_blamed_for_duplicate(repo: Path) -> None:
    old = HEADER + "    time.sleep(1)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = HEADER + "    time.sleep(1)\n    if True:\n        time.sleep(1)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:7:" in result.stdout
    assert f"{TEST}:5:" not in result.stdout


@pytest.mark.parametrize("before,after,findings", [(1, 2, 1), (2, 4, 2)])
def test_identical_calls_on_one_line_count_separately(
    repo: Path, before: int, after: int, findings: int
) -> None:
    def body(count: int) -> str:
        calls = ", ".join("asyncio.sleep(1)" for _ in range(count))
        return HEADER + f"    await asyncio.gather({calls})\n"

    commit(repo, {TEST: body(before)})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: body(after)})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{findings} finding(s)" in result.stdout


@pytest.mark.parametrize("source", ["file", "function"])
def test_moved_wait_below_untouched_duplicate_is_quiet(repo: Path, source: str) -> None:
    other = "packages/core/tests/test_other_clock.py"
    old_target = HEADER + "    time.sleep(1)\n"
    if source == "file":
        commit(repo, {TEST: old_target, other: HEADER + "    time.sleep(1)\n"})
    else:
        commit(repo, {TEST: old_target + "def test_other():\n    time.sleep(1)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new_target = old_target + "    if True:\n        time.sleep(1)\n"
    if source == "file":
        commit(repo, {TEST: new_target, other: None})
    else:
        commit(repo, {TEST: new_target + "def test_other():\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_added_wait_after_two_untouched_duplicates_blames_changed_line(repo: Path) -> None:
    old = HEADER + "    time.sleep(1)\n    time.sleep(1)\n    time.sleep(1)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        HEADER
        + "    time.sleep(1)\n    time.sleep(1)\n    if True:\n        time.sleep(1)\n        time.sleep(1)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert f"{TEST}:5:" not in result.stdout
    assert f"{TEST}:6:" not in result.stdout


def test_new_work_below_untouched_wait_blames_changed_line(repo: Path) -> None:
    old = HEADER + "    await asyncio.wait_for(step_one(), 5)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = old + "    if True:\n        await asyncio.wait_for(step_two(), 5)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:7:" in result.stdout
    assert f"{TEST}:5:" not in result.stdout


def test_unchanged_wait_does_not_pay_another_function_edit(repo: Path) -> None:
    old = (
        "import asyncio\n"
        "async def test_a():\n    await asyncio.wait_for(work(a=1), 5)\n"
        "async def test_b():\n    await asyncio.wait_for(work(b=1), 5)\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = old.replace("work(a=1)", "work(b=1)").replace(
        "async def test_b():\n    await asyncio.wait_for(work(b=1)",
        "async def test_b():\n    await asyncio.wait_for(work(c=1)",
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:5:" in result.stdout


def test_new_wait_in_one_function_is_not_paid_by_reindent_in_another(repo: Path) -> None:
    old = "import time\ndef test_a():\n    pass\n    marker()\ndef test_b():\n    time.sleep(1)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import time\ndef test_a():\n    time.sleep(1)\n    marker()\n"
        "def test_b():\n    if True:\n        time.sleep(1)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:3:" in result.stdout


def test_renamed_function_keeps_its_untouched_wait_credit(repo: Path) -> None:
    old = "import time\ndef test_f():\n    time.sleep(1)\n    marker()\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import time\ndef test_g():\n    time.sleep(1)\n    marker()\n"
        "def test_f():\n    time.sleep(1)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:6:" in result.stdout


def test_new_function_above_untouched_wait_keeps_its_credit(repo: Path) -> None:
    old = "import asyncio\nasync def test_a():\n    marker()\n    await asyncio.wait_for(step_one(), 5)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_a():\n    await asyncio.wait_for(new_work(), 5)\n"
        "    marker()\nasync def test_b():\n    await asyncio.wait_for(step_one(), 5)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:3:" in result.stdout


def test_renamed_tests_cannot_pay_new_test_wait(repo: Path) -> None:
    earlier = "packages/core/tests/test_a_clock.py"
    wait = "    await asyncio.wait_for(entered.wait(), timeout=5)\n"
    old = (
        "import asyncio\n"
        "async def test_a():\n"
        + wait
        + "async def test_b():\n"
        + wait
        + "async def test_new():\n"
        + wait
    )
    commit(repo, {TEST: old, earlier: "import asyncio\nasync def test_old():\n" + wait})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\n"
        "async def test_b():\n"
        + wait
        + "async def test_c():\n"
        + wait
        + "async def test_d():\n"
        + wait
        + "async def test_new():\n    await asyncio.wait_for(alpha(), 5)\n"
    )
    commit(repo, {TEST: new, earlier: None})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


@pytest.mark.parametrize("source", ["file", "function"])
def test_deleted_identical_wait_cannot_free_untouched_credit(repo: Path, source: str) -> None:
    earlier = "packages/core/tests/test_a_clock.py"
    wait = "    await asyncio.wait_for(entered.wait(), timeout=5)\n"
    old = "import asyncio\nasync def test_a():\n    marker()\n" + wait
    if source == "file":
        commit(repo, {TEST: old, earlier: "import asyncio\nasync def test_old():\n" + wait})
    else:
        commit(repo, {TEST: old + "async def test_old():\n" + wait})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_a():\n"
        "    await asyncio.wait_for(new_work(), 5)\n"
        "    marker()\nasync def test_b():\n" + wait
    )
    if source == "file":
        commit(repo, {TEST: new, earlier: None})
    else:
        commit(repo, {TEST: new + "async def test_old():\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:3:" in result.stdout


def test_moved_exact_call_can_release_local_timing_credit(repo: Path) -> None:
    other = "packages/core/tests/test_other_clock.py"
    old = "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(a=1), 5)\n"
    commit(
        repo,
        {
            TEST: old,
            other: "import asyncio\nasync def test_h():\n    await asyncio.wait_for(work(b=1), 5)\n",
        },
    )
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(b=1), 5)\n"
        "    await asyncio.wait_for(work(a=2), 5)\n"
    )
    commit(repo, {TEST: new, other: None})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_identical_moved_call_does_not_release_local_timing_credit(repo: Path) -> None:
    old = (
        "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(a=1), 5)\n"
        "async def test_h():\n    await asyncio.wait_for(work(a=1), 5)\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(a=1), 5)\n"
        "    await asyncio.wait_for(work(a=2), 5)\n"
        "async def test_h():\n    pass\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:4:" in result.stdout


def test_deleted_wait_cannot_pay_new_wait_through_untouched_calls(repo: Path) -> None:
    other = "packages/core/tests/test_other.py"
    existing = "    await asyncio.wait_for(entered.wait(), timeout=5)\n"
    body = "import asyncio\nasync def test_f():\n" + existing * 2
    commit(repo, {TEST: body, other: "import asyncio\nasync def test_g():\n" + existing})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: body + "    await asyncio.wait_for(task, 5)\n", other: None})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:5:" in result.stdout


def test_duplicate_is_named_before_a_same_function_edit(repo: Path) -> None:
    old = (
        "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(x=1), 5)\n"
        "async def test_g():\n    marker()\n    await asyncio.wait_for(work(x=1), 5)\n"
    )
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = (
        "import asyncio\nasync def test_f():\n    await asyncio.wait_for(work(x=1), 5)\n"
        "    await asyncio.wait_for(work(x=1), 5)\n"
        "async def test_g():\n    marker()\n    await asyncio.wait_for(work(z=1), 5)\n"
    )
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:4:" in result.stdout
    assert f"{TEST}:7:" not in result.stdout


def test_unpaid_maximizes_matches_against_brute_force() -> None:
    sys.path.insert(0, str(SCRIPT.parent))
    from check_new_sleeps import Call, unpaid

    def rank(left: Call, right: Call) -> int | None:
        if left.kind != right.kind:
            return None
        local = left.path == right.path and left.scope == right.scope
        exact = left.exact == right.exact
        if local and exact and left.opted_out == right.opted_out:
            return 0
        if local and exact and not left.opted_out and right.opted_out:
            return 1
        if left.opted_out or right.opted_out:
            return None
        if local and left.timing == right.timing:
            return 2
        return 3 if exact else None

    def edge(left: Call, right: Call) -> bool:
        return rank(left, right) is not None

    def brute_force(old: list[Call], new: list[Call]) -> int:
        @cache
        def optimum(index: int, used: int) -> int:
            if index == len(new):
                return 0
            answer = optimum(index + 1, used)
            for old_index, previous in enumerate(old):
                if not used & (1 << old_index) and edge(previous, new[index]):
                    answer = max(answer, 1 + optimum(index + 1, used | (1 << old_index)))
            return answer

        return optimum(0, 0)

    def all_payable(old: list[Call], kept: list[Call]) -> bool:
        @cache
        def assign(index: int, used: int) -> bool:
            if index == len(kept):
                return True
            return any(
                not used & (1 << old_index)
                and edge(previous, kept[index])
                and assign(index + 1, used | (1 << old_index))
                for old_index, previous in enumerate(old)
            )

        return assign(0, 0)

    rng = random.Random(217)
    for _ in range(400):

        def call(index: int) -> Call:
            return Call(
                path=rng.choice(("test_a.py", "test_b.py")),
                line=index + 1,
                end_line=index + 1,
                exact=rng.choice(("alpha()", "beta()", "gamma()")),
                kind=rng.choice(("asyncio.sleep", "asyncio.wait_for")),
                timing=rng.choice(("1", "5")),
                scope=(rng.choice(("test_f", "test_h")),),
                opted_out=rng.choice((False, False, True)),
                gap_only=rng.choice((False, True)),
            )

        old = [call(index) for index in range(rng.randrange(6))]
        new = [call(index) for index in range(rng.randrange(6))]

        # Ranks zero and one are final; maximize only on the calls left after them.
        locked_old: set[int] = set()
        locked_new: set[int] = set()
        order = sorted(
            range(len(new)),
            key=lambda index: (
                new[index].opted_out,
                not new[index].gap_only,
                new[index].path,
                new[index].line,
                index,
            ),
        )
        for stage in (0, 1):
            for new_index in order:
                if new_index in locked_new:
                    continue
                match = next(
                    (
                        old_index
                        for old_index, previous in enumerate(old)
                        if old_index not in locked_old and rank(previous, new[new_index]) == stage
                    ),
                    None,
                )
                if match is not None:
                    locked_old.add(match)
                    locked_new.add(new_index)
        remaining_old = [item for index, item in enumerate(old) if index not in locked_old]
        remaining_new = [item for index, item in enumerate(new) if index not in locked_new]
        missing = unpaid(old, new)
        assert len(missing) == len(set(missing))
        assert not locked_new.intersection(missing)
        kept = [
            item
            for index, item in enumerate(new)
            if index not in locked_new and index not in missing
        ]
        assert all_payable(remaining_old, kept), (old, new, missing)
        assert len(missing) == len(remaining_new) - brute_force(remaining_old, remaining_new), (
            old,
            new,
            missing,
        )


def test_thousand_identical_waits_match_without_recursion() -> None:
    sys.path.insert(0, str(SCRIPT.parent))
    from check_new_sleeps import Call, unpaid

    old = [
        Call("test.py", index + 1, index + 1, "asyncio.sleep(1)", "asyncio.sleep", "1", ("test_f",))
        for index in range(1000)
    ]
    new = [
        Call(
            "test.py",
            index + 1,
            index + 1,
            "asyncio.sleep(1)",
            "asyncio.sleep",
            "1",
            ("test_f",),
        )
        for index in range(1000)
    ]
    assert unpaid(old, new) == []


def test_reindent_without_a_new_wait_is_quiet(repo: Path) -> None:
    old = HEADER + "    time.sleep(1)\n    time.sleep(1)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = HEADER + "    time.sleep(1)\n    if True:\n        time.sleep(1)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("old_name,new_name", [("a", "z"), ("z", "a")])
def test_changed_work_in_another_file_is_new(repo: Path, old_name: str, new_name: str) -> None:
    old = f"packages/core/tests/test_{old_name}_clock.py"
    new = f"packages/core/tests/test_{new_name}_clock.py"
    commit(repo, {old: HEADER + "    await asyncio.wait_for(old_work(), 5)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {old: None, new: HEADER + "    await asyncio.wait_for(other(), 5)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{new}:5:" in result.stdout


def test_changed_work_in_another_function_is_new(repo: Path) -> None:
    old = HEADER + "    await asyncio.wait_for(old_work(), 5)\n"
    commit(repo, {TEST: old})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = HEADER + "    pass\nasync def test_other():\n    await asyncio.wait_for(other(), 5)\n"
    commit(repo, {TEST: new})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


def test_duplicate_inserted_above_existing_call_reports_added_line(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    work()\n    time.sleep(1)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    time.sleep(1)\n    work()\n    time.sleep(1)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:5:" in result.stdout
    assert f"{TEST}:7:" not in result.stdout


def test_duplicate_in_earlier_file_reports_new_file(repo: Path) -> None:
    later = "packages/core/tests/test_z_clock.py"
    earlier = "packages/core/tests/test_a_clock.py"
    commit(repo, {later: HEADER + "    time.sleep(1)\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {earlier: HEADER + "    time.sleep(1)\n", later: HEADER + "    time.sleep(1)\n    pass\n"},
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{earlier}:5:" in result.stdout
    assert later not in result.stdout


@pytest.mark.parametrize(
    "header",
    ["++ header", "++ b/packages/core/tests/test_other.py"],
)
def test_added_source_line_cannot_become_a_diff_file_header(repo: Path, header: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: header + "\n" + HEADER + "    pass\n    await asyncio.sleep(0.1)\n"})
    diff = subprocess.check_output(
        ["git", "-C", str(repo), "diff", "--unified=0", base, "HEAD", "--", TEST],
        text=True,
    )
    assert f"\n+{header}\n" in diff
    assert diff.count("@@ -") == 2
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:7:" in result.stdout
    assert "test_other.py" not in result.stdout


def test_diff_without_path_prefix_still_finds_added_call(repo: Path) -> None:
    subprocess.run(["git", "-C", str(repo), "config", "diff.noprefix", "true"], check=True)
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    await asyncio.sleep(0.1)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:5:" in result.stdout


def test_test_file_with_a_non_ascii_name_is_still_read(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    path = "packages/core/tests/test_caf\u00e9.py"
    commit(repo, {path: HEADER + "    await asyncio.sleep(0.1)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{path}:5:" in result.stdout


def test_merged_hunks_setting_does_not_blame_an_untouched_call(repo: Path) -> None:
    subprocess.run(["git", "-C", str(repo), "config", "diff.interHunkContext", "5"], check=True)
    sleep = "    await asyncio.sleep(0.1)\n"
    commit(repo, {TEST: HEADER + "    a = 1\n    b = 1\n" + sleep + "    c = 1\n"})
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    a = 2\n" + sleep + "    b = 1\n" + sleep + "    c = 2\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:6:" in result.stdout
    assert f"{TEST}:8:" not in result.stdout


def test_stopped_clock_body_is_exempt(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "from daimon.testing.stopped_clock import stopped_clock\n"
        + HEADER
        + "    with stopped_clock():\n        await asyncio.sleep(0.05)\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "body",
    [
        (
            "async def slow():\n    await asyncio.sleep(5)\n"
            "async def test_clock():\n"
            "    with stopped_clock():\n        await slow()\n"
        ),
        (
            "@pytest.fixture\ndef clock():\n"
            "    with stopped_clock():\n        yield\n"
            "async def test_clock(clock):\n    await asyncio.sleep(5)\n"
        ),
        (
            "async def slow():\n    await asyncio.sleep(5)\n"
            "def test_clock():\n"
            "    with stopped_clock():\n        run_callback(slow)\n"
        ),
        (
            "async def slow():\n    await asyncio.sleep(5)\n"
            "async def test_clock():\n"
            "    with stopped_clock():\n        asyncio.create_task(slow())\n"
        ),
    ],
)
def test_clock_indirection_is_reported(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {
            TEST: "import asyncio\nimport pytest\n"
            "from daimon.testing.stopped_clock import stopped_clock\n" + body
        },
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout
    assert (
        "A wait that runs under stopped_clock through a helper or fixture needs an opt-out"
        in result.stdout
    )
    assert "# sleep-ok: <reason>" in result.stdout


@pytest.mark.parametrize(
    "body",
    [
        "    with stopped_clock():\n        async def slow():\n            await asyncio.sleep(5)\n",
        "    with stopped_clock():\n        slow = lambda: asyncio.sleep(5)\n",
        "    with stopped_clock():\n        delays = (asyncio.sleep(5) for _ in range(1))\n",
    ],
)
def test_nested_wait_inside_stopped_clock_is_exempt(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {
            TEST: "import asyncio\nfrom daimon.testing.stopped_clock import stopped_clock\nasync def test_clock():\n"
            + body
        },
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("signature", ["value=time.sleep(1), /", "*, value=time.sleep(1)"])
def test_wait_in_positional_or_keyword_only_default_is_reported(repo: Path, signature: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: f"import time\ndef test_clock({signature}):\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


def test_wait_in_default_argument_is_reported(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: "import time\ndef test_clock(value=time.sleep(1)):\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


def test_wait_in_decorator_is_reported(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: "import time\n@mark(time.sleep(1))\ndef test_clock():\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


@pytest.mark.parametrize(
    "declaration", ["def test_f[T: time.sleep(1)]():", "class TestF[T: time.sleep(1)]:"]
)
def test_wait_in_type_parameter_is_reported(repo: Path, declaration: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: f"import time\n{declaration}\n    pass\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_synchronous_sleep_inside_stopped_clock_is_still_real(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "from daimon.testing.stopped_clock import stopped_clock\n"
        + HEADER
        + "    with stopped_clock():\n        time.sleep(0.05)\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{TEST}:7:" in result.stdout
    assert "stopped_clock does not stop time.sleep" in result.stdout


def test_github_warning_and_advisory_exit(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {TEST: HEADER + "    time.sleep(1)\n"})
    result = check(repo, base, github=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"::warning file={TEST},line=5," in result.stdout
    assert (
        "A wait that runs under stopped_clock through a helper or fixture needs an opt-out"
        in result.stdout
    )
    assert "# sleep-ok: <reason>" in result.stdout
    blocking = check(repo, base, blocking=True, github=True)
    assert blocking.returncode == 1, blocking.stdout + blocking.stderr
    assert f"::error file={TEST},line=5," in blocking.stdout


def test_invalid_base_is_advisory_only(repo: Path) -> None:
    advisory = check(repo, "no-such-base", github=True)
    assert advisory.returncode == 0, advisory.stdout + advisory.stderr
    assert "::warning" in advisory.stdout
    blocking = check(repo, "no-such-base", blocking=True, github=True)
    assert blocking.returncode != 0, blocking.stdout + blocking.stderr
    assert "::error" in blocking.stdout


def test_new_test_file_counts_each_added_line(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    new = "packages/core/tests/test_new_clock.py"
    commit(repo, {new: HEADER + "    time.sleep(1)\n    time.sleep(2)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{new}:5:" in result.stdout
    assert f"{new}:6:" in result.stdout
    assert "2 finding(s)" in result.stdout


def test_non_test_file_is_out_of_scope(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(repo, {"packages/core/daimon/core/clock.py": "import time\ntime.sleep(1)\n"})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_push_without_base_is_a_noop(repo: Path) -> None:
    commit(repo, {TEST: HEADER + "    time.sleep(1)\n"})
    result = check(repo, None, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr
