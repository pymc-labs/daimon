"""In-memory capture for tests that exercise the production Sentry setup."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from functools import partial
from typing import TYPE_CHECKING

import pytest
import sentry_sdk
from daimon.core.observability import init_sentry
from sentry_sdk.integrations.asyncio import AsyncioIntegration, enable_asyncio_integration
from sentry_sdk.transport import Transport

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from sentry_sdk.envelope import Envelope
    from sentry_sdk.integrations import Integration


class CapturingTransport(Transport):
    def __init__(self) -> None:
        super().__init__()
        self.payloads: list[object] = []
        self.envelopes: list[bytes] = []

    def capture_envelope(self, envelope: Envelope) -> None:
        self.envelopes.append(envelope.serialize())
        for item in envelope.items:
            self.payloads.append(
                item.payload.json if item.payload.json is not None else item.payload.bytes
            )

    def rendered(self) -> str:
        return repr(self.payloads)


@contextmanager
def _task_factory_kept() -> Iterator[asyncio.AbstractEventLoop | None]:
    """Sentry's asyncio integration wraps every task of the running loop and never stops;
    the tests share one loop, so a later test would get its tasks wrapped too."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        yield None
        return
    factory = loop.get_task_factory()
    try:
        yield loop
    finally:
        loop.set_task_factory(factory)


@contextmanager
def capture_sentry(*, integrations: Sequence[Integration] = ()) -> Iterator[CapturingTransport]:
    transport = CapturingTransport()
    global_scope = sentry_sdk.get_global_scope()
    previous_client = global_scope.client

    with (
        _task_factory_kept() as loop,
        sentry_sdk.isolation_scope(),
        pytest.MonkeyPatch.context() as monkeypatch,
    ):
        monkeypatch.setattr(sentry_sdk, "init", partial(sentry_sdk.init, transport=transport))
        try:
            init_sentry(
                dsn="https://public@o0.ingest.sentry.io/0",
                environment="test",
                process="mcp",
                release=None,
                traces_sample_rate=1.0,
                integrations=list(integrations),
            )
            # Sentry installs integrations once per process. Each capture gives back
            # the loop's task factory, so reattach the wrapper when requested again.
            if loop is not None and sentry_sdk.get_client().get_integration(AsyncioIntegration):
                enable_asyncio_integration()
            yield transport
        finally:
            client = global_scope.client
            # A client can propagate traces even after its transport is closed.
            global_scope.set_client(previous_client)
            if client is not previous_client:
                client.close()
