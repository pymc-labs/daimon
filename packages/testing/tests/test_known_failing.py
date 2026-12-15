"""A folder's known failures hold only while each fails the way its entry says."""

from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]

_CONFTEST = """
from pathlib import Path

from daimon.testing.known_failing import KnownFailure, mark_known_failing

KNOWN_FAILING = {{
    "test_sample.py::test_known": KnownFailure(
        raises={raises}, match={match!r}, cause="the sample fails on purpose"
    ),
    {extra}
}}


def pytest_collection_modifyitems(session, items):
    mark_known_failing(session, items, Path(__file__).parent, KNOWN_FAILING)
"""

_TESTS = """
def test_known():
    {body}


def test_other():
    pass
"""


def _run(
    pytester: pytest.Pytester,
    *args: str,
    body: str = "raise ValueError('canonical golden changed')",
    raises: str = "ValueError",
    match: str = "golden changed",
    extra: str = "",
) -> pytest.RunResult:
    pytester.makeconftest(_CONFTEST.format(raises=raises, match=match, extra=extra))
    pytester.makepyfile(test_sample=_TESTS.format(body=body))
    return pytester.runpytest("-p", "no:xdist", "-p", "no:cacheprovider", *args)


@pytest.mark.parametrize(
    ("change", "outcomes"),
    [
        ({}, {"passed": 1, "xfailed": 1}),
        ({"body": "pass"}, {"passed": 1, "failed": 1}),
        ({"body": "raise KeyError('canonical golden changed')"}, {"passed": 1, "failed": 1}),
        ({"body": "raise ValueError('another fault')"}, {"passed": 1, "failed": 1}),
    ],
    ids=["fails-as-named", "passes", "another-exception", "another-message"],
)
def test_a_known_failure_holds_only_while_it_fails_as_named(
    pytester: pytest.Pytester, change: dict[str, str], outcomes: dict[str, int]
) -> None:
    _run(pytester, **change).assert_outcomes(**outcomes)


_GONE = '"test_sample.py::test_gone": KnownFailure(raises=ValueError, match="x", cause="gone"),'


def test_a_name_no_test_has_fails_a_run_of_the_whole_folder(pytester: pytest.Pytester) -> None:
    whole = _run(pytester, extra=_GONE)
    whole.assert_outcomes(passed=1, xfailed=1, failed=1)
    whole.stdout.fnmatch_lines(
        ["  test_sample.py::test_gone", "FAILED conftest.py::known failures*"]
    )


@pytest.mark.parametrize(
    "args",
    [
        ("test_sample.py::test_other",),
        ("-p", "daimon.testing.ci_shard", "--ci-shard-index=0", "--ci-shard-count=2"),
        ("--ignore=test_elsewhere.py",),
        ("--ignore-glob=*_elsewhere.py",),
    ],
    ids=["one-test", "one-shard", "ignore", "ignore-glob"],
)
def test_a_run_that_leaves_tests_out_does_not_check_the_names(
    pytester: pytest.Pytester, args: tuple[str, ...]
) -> None:
    result = _run(pytester, *args, extra=_GONE)
    assert result.ret == pytest.ExitCode.OK
    assert "known failures" not in result.stdout.str()
