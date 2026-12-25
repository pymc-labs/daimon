"""Black-box conformance kit for ``daimon-harness/0``: point it at a base URL and a fake model.

``run_conformance(HarnessTarget(...))`` exercises turn lifecycle, idempotent replay, event
cursors, approvals, cancel, restart without re-run, usage metering, skills, MCP and tool
projection over HTTP, and reports PASS, SKIP (with a reason) or FAIL per case.

A case that needs a capability the harness does not list (``Case.needs``) is skipped with that
reason. So is one that needs something the caller did not supply: a restart hook, a
``FakeProvider`` (a provider registered in the harness whose endpoint is the fake model; the
model cases send ``<provider id>/<name>``), a multi-session harness or a way to break the model
list. Skipped is never passed. ``live_probe`` is the operator's check against a real provider;
no test or CI job runs it.
"""

from .cases import CASES, Case
from .client import HarnessClient, parse_sse
from .runner import format_report, run_conformance
from .target import (
    CaseResult,
    FakeProvider,
    HarnessTarget,
    ModelScripter,
    RestartHook,
    SkipCase,
)

__all__ = [
    "CASES",
    "Case",
    "CaseResult",
    "FakeProvider",
    "HarnessClient",
    "HarnessTarget",
    "ModelScripter",
    "RestartHook",
    "SkipCase",
    "format_report",
    "parse_sse",
    "run_conformance",
]
