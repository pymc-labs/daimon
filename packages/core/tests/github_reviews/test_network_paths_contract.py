"""Every external request by a review ask crosses its lease and block guard."""

from __future__ import annotations

import ast
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[2] / "daimon/core/github_reviews"
PROVIDER_REQUESTS = {
    "create_environment",
    "upload_archive",
    "delete_environment",
    "create",
    "get",
    "cancel",
    "open_stream",
    "open_file",
    "list_files",
    "complete",
}


def _calls(path: Path) -> list[tuple[str, str]]:
    tree = ast.parse(path.read_text())
    return [
        (ast.unparse(node.func.value), node.func.attr)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    ]


def test_every_network_edge_uses_the_guarded_clients() -> None:
    for path in SOURCE.rglob("*.py"):
        name = path.relative_to(SOURCE).as_posix()
        calls = _calls(path)
        raw_http = [
            method
            for receiver, method in calls
            if receiver in {"self._http", "self.http", "http"}
            and method in {"request", "stream", "get", "post", "delete", "patch", "put"}
        ]
        provider = [
            method
            for receiver, method in calls
            if (
                receiver in {"transport", "completions", "self.source"}
                or receiver.endswith((".transport", ".completions"))
            )
            and method in PROVIDER_REQUESTS
        ]
        assert not raw_http or name == "client.py", (
            f"unguarded GitHub request in {name}: {raw_http}"
        )
        assert not provider or name == "workers.py", (
            f"unguarded provider request in {name}: {provider}"
        )

    client = (SOURCE / "client.py").read_text()
    worker = (SOURCE / "workers.py").read_text()
    runner = (SOURCE / "runner.py").read_text()
    builder = (SOURCE / "build.py").read_text()
    assert "guard: RequestGuard" in client
    assert "await self._guard.before_github" in client
    assert "await self.before(" in worker
    assert "_GuardedTransport(self.transport, before)" in worker
    assert "_GuardedCompletions(self.completions, before)" in worker
    assert runner.count("self.worker.guarded(") == 2, "run and cleanup both bind the guard"
    assert "configured_transport(api_key=key)" in builder
    assert "configured_completions(api_key=key" in builder
    assert "return ReviewRunner(sm, settings, http, worker())" in builder
