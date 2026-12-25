"""A Gemini chat's files: the real driver over its fake transport, with a workspace snapshot."""

from __future__ import annotations

import io
import tarfile
from datetime import UTC, datetime

from daimon.core.output_runtime import ArtifactOutputRuntime
from mux.contracts.actions import UserMessage
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec, EnvironmentSpec, SessionSpec
from mux.drivers.gemini import GeminiManagedAgents
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
FILES = {"report.csv": b"a,b\n1,2\n", "notes.txt": b"hello"}


def snapshot(files: dict[str, bytes], links: tuple[str, ...] = ()) -> bytes:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as archive:
        for path, data in files.items():
            info = tarfile.TarInfo(path)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        for path in links:
            info = tarfile.TarInfo(path)
            info.type, info.linkname = tarfile.SYMTYPE, "../../elsewhere"
            archive.addfile(info)
    return out.getvalue()


async def gemini_outputs(
    files: dict[str, bytes] | None = None, *, page_limit: int = 200, max_pages: int = 50
) -> tuple[ArtifactOutputRuntime, FakeTransport]:
    """A chat's output runtime over the real driver, and the transport that holds its files."""
    transport = FakeTransport()
    ma = GeminiManagedAgents(
        transport, storage=MemoryStorage(), state_store=MemoryStateStore(), account_scope_id="p"
    )
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        key="agent",
    )
    env = await ma.environments.create(SCOPE, EnvironmentSpec(name="e"), key="env")
    session = await ma.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=env.ref,
            config_revision=1,
            extensions={
                "gemini.session": ExtensionConfig(
                    namespace="gemini.session",
                    version=1,
                    value={
                        "thread": {
                            "channel": {"tenant_id": "t", "platform": "discord", "channel_id": "c"},
                            "thread_id": "th",
                        },
                        "binding_id": "binding",
                    },
                )
            },
        ),
        key="session",
    )
    stamp = datetime.now(UTC).isoformat()
    transport.responses.append(
        {
            "id": "i1",
            "status": "completed",
            "created": stamp,
            "updated": stamp,
            "environment_id": "e1",
            "steps": [],
            "usage": None,
        }
    )
    await ma.events.send(
        SCOPE, session.ref, (UserMessage(content=(TextPart(text="hi"),)),), key="s"
    )
    transport.snapshots["e1"] = snapshot(files or FILES)
    return (
        ArtifactOutputRuntime(
            ma.artifacts, session.ref, scope=SCOPE, page_limit=page_limit, max_pages=max_pages
        ),
        transport,
    )
