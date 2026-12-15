"""Tests a folder knows fail today, run in CI as strict expected failures.

A folder's conftest names each test with the error it fails with and the cause. The run
fails when a named test passes, when it fails with another error, or when a name matches no
test of a folder the run collected whole (as a failing `conftest.py::known failures` test),
so the list cannot outlive the faults it names.
"""

from __future__ import annotations

import re
from collections.abc import Generator, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

_PLUGIN = "daimon-known-failing"


@dataclass(frozen=True)
class KnownFailure:
    """How a test fails today: the exception, a regular expression its message holds (searched
    with `re.search`) and the cause."""

    raises: type[BaseException]
    match: str
    cause: str


_KNOWN = pytest.StashKey[KnownFailure]()


def mark_known_failing(
    session: pytest.Session,
    items: list[pytest.Item],
    folder: Path,
    known: Mapping[str, KnownFailure],
) -> None:
    """Mark each test under `folder` that `known` names (`file.py::test`, or
    `file.py::test[case]` for one case) as a strict expected failure of its exception.

    Call it from the folder's `pytest_collection_modifyitems`. When the run collected the
    whole folder, a name that matches no test adds a failing test that lists it.
    """
    config = session.config
    if not config.pluginmanager.has_plugin(_PLUGIN):
        config.pluginmanager.register(_MessageCheck(), _PLUGIN)
    unused = set(known)
    for item in items:
        if not item.path.is_relative_to(folder):
            continue
        file = item.path.relative_to(folder).as_posix()
        originalname = getattr(item, "originalname", item.name)
        for key in (f"{file}::{item.name}", f"{file}::{originalname}"):
            if key in known:
                failure = known[key]
                unused.discard(key)
                item.stash[_KNOWN] = failure
                item.add_marker(
                    pytest.mark.xfail(reason=failure.cause, raises=failure.raises, strict=True)
                )
                break
    if unused and _collected_whole(config, folder):
        conftest = folder / "conftest.py"
        shown = (
            conftest.relative_to(config.rootpath)
            if conftest.is_relative_to(config.rootpath)
            else conftest
        )
        # pytest types `from_parent`'s keywords as untyped.
        missing = _UnknownNames.from_parent(  # pyright: ignore[reportUnknownMemberType]
            session,
            name="known failures",
            path=conftest,
            nodeid=f"{shown.as_posix()}::known failures",
        )
        missing.names = sorted(unused)
        items.insert(0, missing)


class _UnknownNames(pytest.Item):
    """Fails with the known-failure names no collected test of the folder has."""

    names: list[str]

    def runtest(self) -> None:
        listed = "\n  ".join(self.names)
        pytest.fail(
            f"no collected test has these names; fix the name or remove the entry:\n  {listed}",
            pytrace=False,
        )

    def reportinfo(self) -> tuple[Path, int | None, str]:
        return self.path, None, self.name


def _collected_whole(config: pytest.Config, folder: Path) -> bool:
    """Whether the run collects every test file under `folder`: an argument names the folder
    or one above it, and no shard, `--ignore`, `--ignore-glob` or last-failed run leaves
    tests out."""
    if (
        (config.getoption("ci_shard_count", None) or 1) > 1
        or config.getoption("ignore", None)
        or config.getoption("ignore_glob", None)
        or config.getoption("lf", False)
    ):
        return False
    for arg in config.args:
        path, node, _ = arg.partition("::")
        if not node and folder.is_relative_to((config.invocation_params.dir / path).resolve()):
            return True
    return False


class _MessageCheck:
    """Fails a known failure whose exception is of the named type but says something else."""

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_makereport(
        self, item: pytest.Item, call: pytest.CallInfo[None]
    ) -> Generator[None, pytest.TestReport, pytest.TestReport]:
        report = yield
        failure = item.stash.get(_KNOWN, None)
        if failure is None or call.excinfo is None or not hasattr(report, "wasxfail"):
            return report
        message = str(call.excinfo.value)
        if not re.search(failure.match, message):
            report.outcome = "failed"
            del report.wasxfail
            report.sections.append(
                (
                    "known failure",
                    f"expected {failure.raises.__name__} matching {failure.match!r}, "
                    f"got {call.excinfo.typename}: {message}",
                )
            )
        return report
