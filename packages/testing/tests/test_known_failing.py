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


def test_a_name_no_test_has_fails_a_run_of_the_whole_folder(pytester: pytest.Pytester) -> None:
    extra = '"test_sample.py::test_gone": KnownFailure(raises=ValueError, match="x", cause="gone"),'
    whole = _run(pytester, extra=extra)
    whole.assert_outcomes(passed=1, xfailed=1, failed=1)
    whole.stdout.fnmatch_lines(
        ["  test_sample.py::test_gone", "FAILED conftest.py::known failures*"]
    )
    _run(pytester, "test_sample.py::test_other", extra=extra).assert_outcomes(passed=1)
