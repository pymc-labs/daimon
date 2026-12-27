"""The scheduled clock shift and its suite selection."""

import glob
import os
import re
import subprocess
import sys
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any
from xml.etree import ElementTree

import pytest
import yaml

from scripts.ci.clock_ahead import NOT_JUDGED_MIXED_CLOCK, compare, failing_ids, legs

_ROOT = Path(__file__).resolve().parents[1]


def test_clock_ahead_plugin_moves_a_ticking_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    before = datetime.now(UTC)
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "30")
    clock_ahead.pytest_load_initial_conftests(None, None, [])
    try:
        first = datetime.now(UTC)
        assert before + timedelta(days=30) <= first < before + timedelta(days=30, seconds=2)
        deadline = monotonic() + 0.01
        later = datetime.now(UTC)
        while later <= first and monotonic() < deadline:
            later = datetime.now(UTC)
        assert later > first
    finally:
        clock_ahead.stop_clock()


def test_clock_ahead_plugin_rejects_zero_days(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "0")
    with pytest.raises(ValueError, match="must be positive"):
        clock_ahead.pytest_load_initial_conftests(None, None, [])


def test_clock_ahead_defaults_when_no_dispatch_input(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    before = datetime.now(UTC)
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "")
    clock_ahead.pytest_load_initial_conftests(None, None, [])
    try:
        assert before + timedelta(days=30) <= datetime.now(UTC)
    finally:
        clock_ahead.stop_clock()


def test_every_testpath_has_a_clock_leg() -> None:
    """Shell-expanded leg paths assign each default pytest test file to one suite."""
    config = tomllib.loads((_ROOT / "pyproject.toml").read_text())
    paths = config["tool"]["pytest"]["ini_options"]["testpaths"]
    all_files: set[Path] = set()
    for path in paths:
        files = set((_ROOT / path).rglob("test_*.py")) | set((_ROOT / path).rglob("*_test.py"))
        assert files, f"no tests found under {path}"
        all_files.update(files)

    owners: dict[Path, set[str]] = {file: set() for file in all_files}
    for suite, targets in {str(leg["suite"]): str(leg["paths"]) for leg in legs()}.items():
        for target in targets.split():
            matches = [_ROOT / match for match in glob.glob(target, root_dir=_ROOT)]
            assert matches, f"no shell match for {suite}: {target}"
            for match in matches:
                if match.is_dir():
                    selected = set(match.rglob("test_*.py")) | set(match.rglob("*_test.py"))
                else:
                    selected = {match}
                for file in selected & all_files:
                    owners[file].add(suite)
    assert all(len(suites) == 1 for suites in owners.values()), {
        file.relative_to(_ROOT).as_posix(): sorted(suites)
        for file, suites in owners.items()
        if len(suites) != 1
    }


def test_every_suite_has_all_of_its_shards() -> None:
    groups: dict[str, list[dict[str, str | int]]] = {}
    for leg in legs():
        groups.setdefault(str(leg["suite"]), []).append(leg)
    for suite, suite_legs in groups.items():
        sizes = {int(leg["shards"]) for leg in suite_legs}
        paths = {str(leg["paths"]) for leg in suite_legs}
        assert len(sizes) == 1, suite
        assert len(paths) == 1, suite
        assert sorted(int(leg["shard"]) for leg in suite_legs) == list(range(next(iter(sizes)))), (
            suite
        )


def test_clock_workflow_is_read_only_and_checks_out_full_history() -> None:
    workflow = yaml.safe_load((_ROOT / ".github/workflows/clock-ahead.yml").read_text())
    assert workflow["permissions"] == {"contents": "read"}
    plan_step = next(step for step in workflow["jobs"]["plan"]["steps"] if step.get("id") == "legs")
    assert plan_step["run"] == "python3 scripts/ci/clock_ahead.py matrix"
    assert plan_step["env"]["CLOCK_AHEAD_DAYS"] == "${{ inputs.days }}"
    report_step = next(
        step
        for step in workflow["jobs"]["compare"]["steps"]
        if step.get("name") == "Report newly failing tests"
    )
    assert report_step["env"]["CLOCK_AHEAD_DAYS"] == "${{ inputs.days }}"
    pytest_steps = [
        step
        for step in workflow["jobs"]["compare"]["steps"]
        if str(step.get("name", "")).startswith("Run ${{ matrix.suite }}")
    ]
    assert len(pytest_steps) == 2
    assert all("uv run --with time-machine==3.6.0 pytest" in step["run"] for step in pytest_steps)
    for job in workflow["jobs"].values():
        for step in job["steps"]:
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                assert step["with"]["fetch-depth"] == 0


def test_matrix_writes_one_output_line(tmp_path: Path) -> None:
    output = tmp_path / "github-output"
    output.touch()
    result = subprocess.run(
        [sys.executable, "scripts/ci/clock_ahead.py", "matrix"],
        cwd=_ROOT,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""
    assert len(output.read_text().splitlines()) == 1


def test_matrix_rejects_manual_zero_before_starting_legs(tmp_path: Path) -> None:
    output = tmp_path / "github-output"
    output.touch()
    result = subprocess.run(
        [sys.executable, "scripts/ci/clock_ahead.py", "matrix"],
        cwd=_ROOT,
        env={**os.environ, "CLOCK_AHEAD_DAYS": "0", "GITHUB_OUTPUT": str(output)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert "CLOCK_AHEAD_DAYS must be positive" in result.stderr
    assert output.read_text() == ""


def test_clock_workflow_pins_every_third_party_action() -> None:
    workflow = yaml.safe_load((_ROOT / ".github/workflows/clock-ahead.yml").read_text())
    uses = [
        step["uses"] for job in workflow["jobs"].values() for step in job["steps"] if "uses" in step
    ]
    assert uses
    for action in uses:
        if not action.startswith("./"):
            assert re.fullmatch(r"[\w.-]+/[\w./-]+@[0-9a-f]{40}", action), action


def test_harness_installs_match_ci() -> None:
    ci = yaml.safe_load((_ROOT / ".github/workflows/ci.yml").read_text())
    ahead = yaml.safe_load((_ROOT / ".github/workflows/clock-ahead.yml").read_text())

    def install_steps(workflow: dict[str, Any], job: str, next_step: str) -> list[dict[str, Any]]:
        steps = workflow["jobs"][job]["steps"]
        start = next(
            i + 1
            for i, step in enumerate(steps)
            if step.get("uses") == "./.github/actions/setup-daimon"
        )
        end = next(i for i, step in enumerate(steps) if step.get("name") == next_step)
        return steps[start:end]

    expected = install_steps(ci, "pytest-light", "pytest (${{ matrix.suite }})")
    assert len(expected) == 3
    assert install_steps(ahead, "compare", "Run ${{ matrix.suite }} on the real date") == expected


def test_comparison_uses_real_pytest_junit_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "test_cases.py").write_text(
        "import os\n"
        "def test_old():\n    assert False\n"
        "def test_future():\n    assert os.environ['REPORT_MODE'] != 'ahead'\n"
    )
    (tmp_path / "test_broken.py").write_text('raise RuntimeError("collection error")\n')
    reports = []
    for mode in ("real", "ahead"):
        report = tmp_path / f"{mode}.xml"
        env = {**os.environ, "REPORT_MODE": mode, "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-c",
                "/dev/null",
                "--rootdir",
                str(tmp_path),
                str(tmp_path),
                "--continue-on-collection-errors",
                f"--junitxml={report}",
                "-q",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 1, result.stdout + result.stderr
        cases = list(ElementTree.parse(report).getroot().iter("testcase"))
        assert all("file" not in case.attrib for case in cases)
        assert any(case.get("classname") == "" and case.find("error") is not None for case in cases)
        reports.append(report)
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "30")
    assert compare(reports[0], reports[0], "sample") == 1
    assert "Clock shift outside the allowed window" in summary.read_text()
    _shift_junit_timestamp(reports[1], 30)
    assert compare(reports[0], reports[1], "sample") == 1
    assert "test_cases::test_future" in summary.read_text()
    shifted_real = tmp_path / "shifted-real.xml"
    shifted_real.write_bytes(reports[0].read_bytes())
    _shift_junit_timestamp(shifted_real, 30)
    assert compare(reports[0], shifted_real, "sample") == 0
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "7")
    assert compare(reports[0], shifted_real, "sample") == 1
    # One day asked, reports half a day apart: a clock that never moved must not pass.
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "1")
    half_day = tmp_path / "half-day.xml"
    half_day.write_bytes(reports[0].read_bytes())
    _shift_junit_timestamp(half_day, 0.5)
    assert compare(reports[0], half_day, "sample") == 1


def _shift_junit_timestamp(report: Path, days: float) -> None:
    tree = ElementTree.parse(report)
    suite = next(tree.getroot().iter("testsuite"))
    timestamp = suite.get("timestamp")
    assert timestamp is not None
    suite.set("timestamp", (datetime.fromisoformat(timestamp) + timedelta(days=days)).isoformat())
    tree.write(report)


# Captured failure text: harness and core (1/6) logs from run 52156241954.
_REPOSITORY_FAILURE = (
    "tmp_path = PosixPath('/tmp/pytest-of-runner/pytest-1/popen-gw1/test_"
    "real_git_clones_fetches_a0')\n"
    "monkeypatch = <_pytest.monkeypatch.MonkeyPatch object at 0x7f5191325"
    "790>\n"
    "\n"
    "    async def test_real_git_clones_fetches_and_pushes_only_as_the_gr"
    "ant_allows(\n"
    "        tmp_path: Path, monkeypatch: pytest.MonkeyPatch\n"
    "    ) -> None:\n"
    "        ca, certificate, key = certificates(tmp_path)\n"
    '        monkeypatch.setenv("SSL_CERT_FILE", str(ca))  # the forwarde'
    "r's TLS trusts the test's CA\n"
    '        monkeypatch.delenv("HARNESS_TOOL_ENV", raising=False)\n'
    '        root, source = tmp_path / "host" / "owner", tmp_path / "sour'
    'ce"\n'
    "        root.mkdir(parents=True)\n"
    '        subprocess.run(["git", "init", "-q", "-b", "main", str(sourc'
    "e)], check=True)\n"
    '        (source / "README").write_text("first")\n'
    '        identity = ["-c", "user.name=test", "-c", "user.email=test@e'
    'xample.com"]\n'
    '        subprocess.run(["git", "-C", str(source), "add", "README"], '
    "check=True)\n"
    '        subprocess.run(["git", "-C", str(source), *identity, "commit'
    '", "-qm", "first"], check=True)\n'
    '        for name in ("name.git", "name-other.git"):\n'
    '            subprocess.run(["git", "clone", "-q", "--bare", str(sour'
    "ce), str(root / name)], check=True)\n"
    '        origin = root / "name.git"\n'
    "    \n"
    '        host = Host(tmp_path / "host")\n'
    "        context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH"
    ")\n"
    "        context.load_cert_chain(certificate, key)\n"
    '        server = await asyncio.start_server(host.serve, "127.0.0.1",'
    " 0, ssl=context)\n"
    '        url = f"https://localhost:{server.sockets[0].getsockname()[1'
    ']}/owner/name"\n'
    '        work = tmp_path / "work"\n'
    "        work.mkdir()\n"
    "        forwarder = RepositoryForwarder()\n"
    "    \n"
    "        async def grant(turn_id: str, token: str, *checkouts: str) -"
    "> None:\n"
    '            """Turn setup as the service runs it: a grant, then the '
    'tool home\'s git config."""\n'
    '            forwarder.revoke("turn-1")  # the first turn has ended\n'
    "            payload: Payload = {\n"
    '                "files": [],\n'
    '                "forward": await forwarder.grant(turn_id, {url + ".g'
    'it": token}),\n'
    '                "repositories": [{"url": url, "path": path, "ref": N'
    "one} for path in checkouts],\n"
    "            }\n"
    "            assert (await asyncio.to_thread(prepare, work, payload))"
    '["failed"] == []\n'
    "    \n"
    "        async def run(*args: str) -> subprocess.CompletedProcess[str"
    "]:\n"
    "            return await asyncio.to_thread(git, work, *args)\n"
    "    \n"
    '        checkout = work / "owner/name"\n'
    "        try:\n"
    "            async with server:\n"
    '                monkeypatch.setenv("HOME", str(work))  # setup\'s own'
    " `git config --global`\n"
    '                monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")\n'
    '>               await grant("turn-1", WRITE_TOKEN, "owner/name")\n'
    "\n"
    "apps/harness/tests/test_repository_git.py:247: \n"
    "_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ "
    "_ _ _ _ _ _ \n"
    "\n"
    "turn_id = 'turn-1', token = 'ghs_write7f3a9c2e1b', checkouts = ('own"
    "er/name',)\n"
    "payload = {'files': [], 'forward': {'https://localhost:37809/owner/n"
    "ame.git': 'http://127.0.0.1:42787/0aa30c2c182f5578b9e62b6b067743ba'}"
    ", 'repositories': [{'path': 'owner/name', 'ref': None, 'url': 'https"
    "://localhost:37809/owner/name'}]}\n"
    "@py_assert0 = ['owner/name']\n"
    "\n"
    "    async def grant(turn_id: str, token: str, *checkouts: str) -> No"
    "ne:\n"
    '        """Turn setup as the service runs it: a grant, then the tool'
    ' home\'s git config."""\n'
    '        forwarder.revoke("turn-1")  # the first turn has ended\n'
    "        payload: Payload = {\n"
    '            "files": [],\n'
    '            "forward": await forwarder.grant(turn_id, {url + ".git":'
    " token}),\n"
    '            "repositories": [{"url": url, "path": path, "ref": None}'
    " for path in checkouts],\n"
    "        }\n"
    '>       assert (await asyncio.to_thread(prepare, work, payload))["fa'
    'iled"] == []\n'
    "E       AssertionError: assert ['owner/name'] == []\n"
    "E         \n"
    "E         Left contains one more item: 'owner/name'\n"
    "E         \n"
    "E         Full diff:\n"
    "E         - []\n"
    "E         + [\n"
    "E         +     'owner/name',\n"
    "E         + ]\n"
    "\n"
    "apps/harness/tests/test_repository_git.py:237: AssertionError"
)

_STORAGE_FAILURE = (
    "azurite_settings = ArtifactsSettings(backend='azure_blob', endpoint_"
    "url=HttpUrl('http://127.0.0.1:32769/localartifacts'), bucket='charts"
    "'...tr(''), azure_connection_string=SecretStr('**********'), azure_c"
    "lient_id=None, region='us-east-1', url_ttl_seconds=600)\n"
    "\n"
    "    async def test_private_upload_sas_read_headers_and_tamper_reject"
    "ion(\n"
    "        azurite_settings: ArtifactsSettings,\n"
    "    ) -> None:\n"
    "        store = build_artifact_store(azurite_settings)\n"
    "        stored = await store.upload_and_presign(\n"
    '            key="tenant/t/account/a/chart report.svg",\n'
    '            content=b"<svg></svg>",\n'
    '            content_type="image/svg+xml",\n'
    "            ttl_seconds=321,\n"
    "        )\n"
    "        parsed = urlsplit(stored.url)\n"
    "        async with httpx.AsyncClient() as client:\n"
    "            response = await client.get(stored.url)\n"
    ">           assert response.status_code == 200\n"
    "E           assert 403 == 200\n"
    "E            +  where 403 = <Response [403 Server failed to authenti"
    "cate the request. Make sure the value of the Authorization header is"
    " formed correctly including the signature.]>.status_code\n"
    "\n"
    "packages/core/tests/artifacts/test_azurite.py:100: AssertionError"
)


def test_mixed_clock_table_matches_real_junit_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert NOT_JUDGED_MIXED_CLOCK
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "30")
    # Collect each real test and let pytest write its JUnit id without starting its external
    # Git or storage service. The comparison below changes only the reported outcome.
    (tmp_path / "clock_id_probe.py").write_text(
        "import pytest\n"
        "def pytest_collection_modifyitems(items):\n"
        "    for item in items:\n"
        "        item.add_marker(pytest.mark.skip(reason='JUnit ID contract only'))\n"
    )
    observed_failures = {
        "apps.harness.tests.test_repository_git::"
        "test_real_git_clones_fetches_and_pushes_only_as_the_grant_allows": _REPOSITORY_FAILURE,
        "packages.core.tests.artifacts.test_azurite::"
        "test_private_upload_sas_read_headers_and_tamper_rejection": _STORAGE_FAILURE,
    }
    assert observed_failures.keys() == NOT_JUDGED_MIXED_CLOCK.keys()
    pythonpath = os.pathsep.join((str(tmp_path), str(_ROOT), os.environ.get("PYTHONPATH", "")))
    for index, (expected_id, exception) in enumerate(NOT_JUDGED_MIXED_CLOCK.items()):
        module, test = expected_id.split("::")
        path = _ROOT / (module.replace(".", "/") + ".py")
        assert path.is_file(), expected_id
        assert exception.reason and "\n" not in exception.reason
        assert all(part in observed_failures[expected_id] for part in exception.failure_text)
        real = tmp_path / f"real-{index}.xml"
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-p",
                "clock_id_probe",
                f"{path}::{test}",
                f"--junitxml={real}",
                "-q",
            ],
            cwd=_ROOT,
            env={**os.environ, "PYTHONPATH": pythonpath},
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        tree = ElementTree.parse(real)
        cases = list(tree.getroot().iter("testcase"))
        assert len(cases) == 1, expected_id
        case = cases[0]
        skipped = case.find("skipped")
        assert skipped is not None, expected_id
        assert f"{case.get('classname')}::{case.get('name')}" == expected_id

        case.remove(skipped)
        failure = ElementTree.SubElement(case, "failure")
        failure.text = observed_failures[expected_id]
        baseline = tmp_path / f"baseline-{index}.xml"
        tree.write(baseline)
        ahead = tmp_path / f"ahead-{index}.xml"
        suite = next(tree.getroot().iter("testsuite"))
        timestamp = suite.get("timestamp")
        assert timestamp is not None
        suite.set("timestamp", (datetime.fromisoformat(timestamp) + timedelta(days=30)).isoformat())
        tree.write(ahead)
        assert failing_ids(ahead) == {expected_id}
        summary = tmp_path / f"summary-{index}.md"
        monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
        assert compare(real, ahead, "harness") == 0
        assert "Not judged: mixed clock" in summary.read_text()
        assert expected_id in summary.read_text()

        assert compare(baseline, ahead, "harness") == 0
        assert summary.read_text().count("Not judged: mixed clock") == 1

        if "test_repository_git" in expected_id:
            # The first grant is still printed as context for a later failure.
            failure.text = observed_failures[expected_id].replace(
                '\n>               await grant("turn-1", WRITE_TOKEN, "owner/name")\n',
                '\n                await grant("turn-1", WRITE_TOKEN, "owner/name")\n',
            )
        else:
            # The signed-link read still returned 403 at the same assertion.
            failure.text = observed_failures[expected_id].replace(
                "Server failed to authenticate the request.", "A different 403 response."
            )
        assert failure.text != observed_failures[expected_id]
        tree.write(ahead)
        summary.unlink()
        assert compare(real, ahead, "harness") == 1
        assert "Not judged: mixed clock" not in summary.read_text()
        assert expected_id in summary.read_text()

        failure.text = "AssertionError: a different failure"
        tree.write(ahead)
        summary.unlink()
        assert compare(real, ahead, "harness") == 1
        assert "Not judged: mixed clock" not in summary.read_text()
        assert expected_id in summary.read_text()

        case.remove(failure)
        error = ElementTree.SubElement(case, "error")
        error.text = observed_failures[expected_id]
        tree.write(ahead)
        summary.unlink()
        assert compare(real, ahead, "harness") == 1
        assert "Not judged: mixed clock" not in summary.read_text()
        assert expected_id in summary.read_text()
