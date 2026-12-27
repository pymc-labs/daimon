"""The new test timing guard checks additions without blocking existing lines."""

import os
import subprocess
import sys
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
    assert f"{TEST}:5:" in result.stdout
    assert f"{TEST}:7:" not in result.stdout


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


def test_helper_called_only_inside_stopped_clock_is_exempt(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "import asyncio\n"
        "async def wait_for_work():\n"
        "    await asyncio.sleep(0.05)\n"
        "async def test_clock():\n"
        "    with stopped_clock():\n"
        "        await wait_for_work()\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_nested_helper_called_inside_stopped_clock_is_exempt(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "import asyncio\n"
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "async def test_clock():\n"
        "    async def blocked():\n"
        "        async with asyncio.timeout(1):\n"
        "            await asyncio.Event().wait()\n"
        "    with stopped_clock():\n"
        "        await blocked()\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_helper_called_outside_stopped_clock_is_reported(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "import asyncio\n"
        "async def wait_for_work():\n"
        "    await asyncio.sleep(0.05)\n"
        "async def test_clock():\n"
        "    with stopped_clock():\n"
        "        await wait_for_work()\n"
        "    await wait_for_work()\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


@pytest.mark.parametrize(
    "body",
    [
        (
            "async def test_first():\n"
            "    async def slow():\n        await asyncio.sleep(5)\n"
            "    with stopped_clock():\n        await slow()\n"
            "async def test_second():\n"
            "    async def slow():\n        await asyncio.sleep(5)\n"
            "    await slow()\n"
        ),
        (
            "async def fetch():\n    await asyncio.sleep(5)\n"
            "class Obj:\n"
            "    async def fetch(self):\n        await asyncio.sleep(5)\n"
            "async def test_clock():\n"
            "    with stopped_clock():\n        await fetch()\n"
            "    await Obj().fetch()\n"
        ),
        (
            "async def slow():\n    await asyncio.sleep(5)\n"
            "async def test_clock():\n"
            "    with stopped_clock():\n        await slow()\n"
            "    run_callback(slow)\n"
        ),
        (
            "async def slow():\n    await asyncio.sleep(5)\n"
            "async def test_clock(monkeypatch):\n"
            "    with stopped_clock():\n        await slow()\n"
            "    monkeypatch.setattr(target, 'slow', slow)\n"
        ),
    ],
)
def test_uncertain_helper_references_are_reported(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {TEST: "import asyncio\nfrom daimon.testing.stopped_clock import stopped_clock\n" + body},
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_collected_test_is_not_a_private_helper(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "import asyncio\nfrom daimon.testing.stopped_clock import stopped_clock\n"
        "async def test_slow():\n    await asyncio.sleep(5)\n"
        "async def test_clock():\n"
        "    with stopped_clock():\n        await test_slow()\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr


def test_stopped_clock_fixture_exempts_test_body(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "import asyncio\n"
        "import pytest\n"
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "@pytest.fixture\n"
        "def clock():\n"
        "    with stopped_clock():\n"
        "        yield\n"
        "async def test_clock(clock):\n"
        "    await asyncio.sleep(0.05)\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "body",
    [
        (
            "@pytest.fixture\n"
            "def clock():\n"
            "    with stopped_clock():\n"
            "        def nested():\n            yield\n"
            "    return nested()\n"
            "async def test_clock(clock):\n    await asyncio.sleep(5)\n"
        ),
        (
            "@pytest.fixture\n"
            "def clock(choice):\n"
            "    if choice:\n"
            "        with stopped_clock():\n            yield\n"
            "    else:\n        yield\n"
            "async def test_clock(clock):\n    await asyncio.sleep(5)\n"
        ),
        (
            "class First:\n"
            "    @pytest.fixture\n"
            "    def clock(self):\n"
            "        with stopped_clock():\n            yield\n"
            "class TestSecond:\n"
            "    async def test_clock(self, clock):\n        await asyncio.sleep(5)\n"
        ),
    ],
)
def test_uncertain_fixture_context_is_reported(repo: Path, body: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    commit(
        repo,
        {
            TEST: "import asyncio\nimport pytest\nfrom daimon.testing.stopped_clock import stopped_clock\n"
            + body
        },
    )
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


def test_class_fixture_overrides_module_clock_fixture(repo: Path) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "import asyncio\nimport pytest\n"
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "@pytest.fixture\ndef clock():\n    with stopped_clock():\n        yield\n"
        "class TestDifferentClock:\n"
        "    @pytest.fixture\n    def clock(self):\n        yield\n"
        "    async def test_wait(self, clock):\n        await asyncio.sleep(5)\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "1 finding(s)" in result.stdout


@pytest.mark.parametrize("parameter", ["*, clock", "clock, /"])
def test_stopped_clock_fixture_parameter_kinds(repo: Path, parameter: str) -> None:
    base = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    body = (
        "import asyncio\nimport pytest\n"
        "from daimon.testing.stopped_clock import stopped_clock\n"
        "@pytest.fixture\ndef clock():\n    with stopped_clock():\n        yield\n"
        f"async def test_clock({parameter}):\n    await asyncio.sleep(5)\n"
    )
    commit(repo, {TEST: body})
    result = check(repo, base, blocking=True)
    assert result.returncode == 0, result.stdout + result.stderr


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
    assert "A helper closure outside stopped_clock needs an opt-out" in result.stdout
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
