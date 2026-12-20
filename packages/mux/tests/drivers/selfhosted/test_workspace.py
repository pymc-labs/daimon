"""A self-hosted session's working files move to a new session through the driver."""

from __future__ import annotations

import base64
import hashlib
import json

import httpx
import pytest
from mux.contracts.resources import ExportRequirements
from mux.errors import ContinuityLost, ProviderError, UnsupportedCapability

from .test_driver import SCOPE, Harness, setup


class WorkspaceHarness(Harness):
    """The C3 fake plus the workspace route: one archive per session."""

    def __init__(self, capabilities: tuple[str, ...] = ("workspace",)) -> None:
        super().__init__(capabilities=capabilities)
        self.archives: dict[str, bytes] = {}
        self.workspace_calls: list[tuple[str, str]] = []
        self.broken = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if not path.endswith("/workspace"):
            return super().handle(request)
        session = path.split("/")[-2]
        assert request.url.params["session_id"] == session
        self.workspace_calls.append((request.method, session))
        if request.method == "POST":
            if session in self.archives:
                return httpx.Response(409, json={"detail": "session_used"})
            body = json.loads(request.content)
            self.archives[session] = base64.b64decode(body["content_b64"])
            return httpx.Response(200, json={"restored": True})
        data = self.archives.get(session, b"")
        return httpx.Response(
            200,
            json={
                "content_b64": base64.b64encode(data).decode(),
                "sha256": hashlib.sha256(data).hexdigest(),
                "left_out": "not a list" if self.broken else ["link"],
                "left_out_count": 3,
            },
        )


async def test_working_files_move_to_a_new_session_and_a_change_is_refused() -> None:
    harness = WorkspaceHarness()
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        driver, session = await setup(client, harness)
        harness.archives[session.ref.id] = b"archive"
        export = await driver.sessions.export(
            SCOPE, session.ref, requested=ExportRequirements(), key="export"
        )
        assert export.manifest_digest == hashlib.sha256(b"archive").hexdigest()
        assert (export.included, export.excluded) == ({"workspace"}, {"transcript"})
        assert export.losses == ("runtime", "left_out:link", "left_out_more:2")
        spec = await driver.sessions.spec(SCOPE, session.ref)
        with pytest.raises(ContinuityLost):
            await driver.sessions.restore(
                SCOPE, export, spec, accept_losses=frozenset({"runtime"}), key="refused"
            )
        accepted = frozenset(export.losses)
        receipt = await driver.sessions.restore(
            SCOPE, export, spec, accept_losses=accepted, key="successor"
        )
        assert receipt.session != session.ref and receipt.accepted_losses == export.losses
        assert harness.archives[receipt.session.id] == b"archive"
        reads = [call for call in harness.workspace_calls if call[0] == "GET"]
        assert len(reads) == 1, "the exported archive is restored without reading it again"
        again = await driver.sessions.restore(
            SCOPE, export, spec, accept_losses=accepted, key="successor"
        )
        assert again.session == receipt.session, "a retry finds the files already there"
        harness.archives[session.ref.id] = b"changed"
        with pytest.raises(ContinuityLost):
            await driver.sessions.restore(SCOPE, export, spec, accept_losses=accepted, key="other")


async def test_a_harness_without_the_route_or_with_a_broken_archive_is_refused() -> None:
    for capabilities, error in (((), UnsupportedCapability), (("workspace",), ProviderError)):
        harness = WorkspaceHarness(capabilities)
        async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
            driver, session = await setup(client, harness)
            harness.broken = True
            with pytest.raises(error):
                await driver.sessions.export(
                    SCOPE, session.ref, requested=ExportRequirements(), key="export"
                )
        assert bool(harness.workspace_calls) == bool(capabilities)
