"""Explicit request-owned Gemini SDK transport, with no ambient routing."""

from __future__ import annotations

import functools
import os
import posixpath
import re
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol, cast
from urllib.parse import urlsplit

import httpx
from pydantic import JsonValue

from mux.contracts.completions import CompletionEffort, CompletionResult, Completions
from mux.contracts.ids import Scope
from mux.drivers import isolated_ssl_context
from mux.drivers.clients import LoopClients, key_digest
from mux.drivers.gemini.catalog_transport import AgentCatalogTransport, SDKAgentCatalogTransport
from mux.drivers.gemini.mcp_auth import RedactedCredential
from mux.drivers.gemini.transport import (
    DispatchCheck,
    EnvironmentListing,
    MountEchoBook,
    Object,
    SDKTransport,
    Transport,
)

if TYPE_CHECKING:
    from google import genai


_TLS_PROXY_ENV = frozenset(
    {
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "SSLKEYLOGFILE",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    }
)


def _require_clean_environment() -> None:
    # Iterate names only: Mapping membership/getenv can read a present value.
    # Unknown provider knobs (including mixed-case names) also refuse; names
    # and values may contain secrets, so neither appears in the exception.
    if any(
        name.upper().startswith(("GOOGLE_", "GEMINI_")) or name.upper() in _TLS_PROXY_ENV
        for name in os.environ
    ):
        raise ValueError("Gemini transport refuses ambient SDK/TLS/proxy configuration")


class _OwnedStream[T](AsyncIterator[T]):
    def __init__(self, source: AsyncIterator[T], close: Callable[[], Awaitable[None]]) -> None:
        self._source, self._close, self._closed = source, close, False

    def __aiter__(self) -> _OwnedStream[T]:
        return self

    async def __anext__(self) -> T:
        if self._closed:
            raise StopAsyncIteration
        try:
            return await anext(self._source)
        except BaseException:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            close = getattr(self._source, "aclose", None)
            if callable(close):
                await cast(Callable[[], Awaitable[None]], close)()
        finally:
            await self._close()


def _sdk_client(
    api_key: str,
    synchronous: httpx.Client,
    asynchronous: httpx.AsyncClient,
    context: ssl.SSLContext,
) -> genai.Client:
    """The SDK client over two HTTP clients the caller owns, with every retry off."""
    from google import genai
    from google.genai.types import HttpOptions, HttpRetryOptions

    client = genai.Client(
        api_key=api_key,
        enterprise=False,
        vertexai=False,
        credentials=None,
        project=None,
        location=None,
        debug_config=genai.client.DebugConfig(
            client_mode=None, replays_directory=None, replay_id=None
        ),
        http_options=HttpOptions(
            base_url="https://generativelanguage.googleapis.com",
            api_version="v1beta",
            httpx_client=synchronous,
            httpx_async_client=asynchronous,
            client_args={"trust_env": False, "verify": context, "proxy": None},
            async_client_args={
                "trust_env": False,
                "verify": context,
                "ssl": context,
                "proxy": None,
            },
            headers={"x-goog-api-key": api_key},
            retry_options=HttpRetryOptions(attempts=1),
        ),
    )
    # The interactions SDK counts retries rather than attempts.
    # Pin the owned clients before exposing any request boundary.
    client._nextgen_client.max_retries = 0  # pyright: ignore[reportPrivateUsage]
    client.aio._nextgen_client.max_retries = 0  # pyright: ignore[reportPrivateUsage]
    return client


@asynccontextmanager
async def _owned_client(api_key: str, *, timeout_s: float = 60) -> AsyncIterator[genai.Client]:
    """A client for one call or stream: built, and closed with both HTTP clients, here."""
    _require_clean_environment()
    # Validate request policy before constructor imports or TLS/HTTP allocation.
    context = isolated_ssl_context()
    with httpx.Client(
        trust_env=False, timeout=timeout_s, verify=context, proxy=None
    ) as synchronous:
        async with httpx.AsyncClient(
            trust_env=False, timeout=timeout_s, verify=context, proxy=None
        ) as asynchronous:
            client = _sdk_client(api_key, synchronous, asynchronous, context)
            try:
                yield client
            finally:
                try:
                    await client.aio.aclose()
                finally:
                    client.close()


@dataclass(frozen=True)
class _SharedClient:
    client: genai.Client
    synchronous: httpx.Client
    asynchronous: httpx.AsyncClient


def _shared_client(api_key: str) -> _SharedClient:
    context = isolated_ssl_context()
    synchronous = httpx.Client(trust_env=False, timeout=60, verify=context, proxy=None)
    asynchronous = httpx.AsyncClient(trust_env=False, timeout=60, verify=context, proxy=None)
    try:
        return _SharedClient(
            _sdk_client(api_key, synchronous, asynchronous, context), synchronous, asynchronous
        )
    except BaseException:
        # Nothing was sent: the async client holds no connection to close.
        synchronous.close()
        raise


async def _close_shared(shared: _SharedClient) -> None:
    try:
        await shared.client.aio.aclose()
    finally:
        try:
            shared.client.close()
        finally:
            try:
                await shared.asynchronous.aclose()
            finally:
                shared.synchronous.close()


class GeminiClients:
    """The process's Gemini SDK clients: one per key per event loop.

    Calls and streams borrow a client and never close it; `aclose` does, at shutdown.
    """

    def __init__(self) -> None:
        self._clients = LoopClients[_SharedClient](_close_shared)

    def get(self, api_key: str) -> genai.Client:
        # The ambient-environment refusal stays per call, not per client.
        _require_clean_environment()
        return self._clients.get(
            (key_digest(api_key),), functools.partial(_shared_client, api_key)
        ).client

    async def aclose(self) -> None:
        await self._clients.aclose()


class _ConfiguredTransport:
    def __init__(
        self,
        api_key: str,
        *,
        protect_storage_credentials: bool = False,
        clients: GeminiClients | None = None,
        dispatch_check: DispatchCheck | None = None,
    ) -> None:
        self._api_key = api_key
        self._clients = clients
        self._dispatch_check = dispatch_check
        self._protect_storage_credentials = protect_storage_credentials
        self._storage_tokens: set[RedactedCredential] = set()
        # Interaction id -> digests of mount and MCP headers sent (never the token).
        self._mount_echoes = MountEchoBook()
        # Shared like the storage tokens: each call gets a fresh SDKTransport, and
        # every later read must scrub a credential an earlier create dispatched.
        self._mcp_tokens: set[RedactedCredential] = set()

    @property
    def dispatch_check(self) -> DispatchCheck | None:
        """The check this transport was made with, as `SDKTransport.dispatch_check`."""
        return self._dispatch_check

    def mount_echo_digests(self, interaction_id: str) -> frozenset[str]:
        return self._mount_echoes.get(interaction_id)

    def bind_mount_echo(self, interaction_id: str, digests: AbstractSet[str]) -> None:
        self._mount_echoes.add(interaction_id, digests)

    def _sdk(self, client: genai.Client) -> SDKTransport:
        return SDKTransport(
            client,
            protect_storage_credentials=self._protect_storage_credentials,
            storage_tokens=self._storage_tokens,
            mount_echoes=self._mount_echoes,
            mcp_tokens=self._mcp_tokens,
            dispatch_check=self.dispatch_check,
        )

    @asynccontextmanager
    async def _client(self, *, timeout_s: float = 60) -> AsyncIterator[genai.Client]:
        if self._clients is not None:
            yield self._clients.get(self._api_key)
            return
        async with _owned_client(self._api_key, timeout_s=timeout_s) as client:
            yield client

    async def create(self, request: Mapping[str, JsonValue]) -> Object:
        async with self._client() as client:
            return await self._sdk(client).create(request)

    async def get(self, interaction_id: str) -> Object:
        async with self._client() as client:
            return await self._sdk(client).get(interaction_id)

    async def delete_interaction(self, interaction_id: str) -> None:
        async with self._client() as client:
            await self._sdk(client).delete_interaction(interaction_id)

    async def cancel(self, interaction_id: str) -> Object:
        async with self._client() as client:
            return await self._sdk(client).cancel(interaction_id)

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        return await self._owned(lambda sdk: sdk.open_file(environment_id, path))

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str:
        async with self._client() as client:
            return await self._sdk(client).create_environment(config)

    async def create_self_hosted_environment(self) -> tuple[str, str]:
        async with self._client() as client:
            return await self._sdk(client).create_self_hosted_environment()

    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        async with self._client() as client:
            await self._sdk(client).upload_archive(
                environment_id, path, archive, overwrite=overwrite
            )

    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        async with self._client() as client:
            return await self._sdk(client).list_files(environment_id, path)

    async def see_environment(self, environment_id: str) -> None:
        async with self._client() as client:
            await self._sdk(client).see_environment(environment_id)

    async def environment_last_used(self, environment_id: str) -> str | None:
        async with self._client() as client:
            return await self._sdk(client).environment_last_used(environment_id)

    async def delete_environment(self, environment_id: str) -> None:
        async with self._client() as client:
            await self._sdk(client).delete_environment(environment_id)

    async def open_stream(
        self,
        interaction_id: str,
        *,
        after: str | None = None,
    ) -> AsyncIterator[Object]:
        return await self._owned(lambda sdk: sdk.open_stream(interaction_id, after=after))

    async def _owned[T](
        self, open_: Callable[[SDKTransport], Awaitable[AsyncIterator[T]]]
    ) -> AsyncIterator[T]:
        """What `open_` opens, with the client it reads from closed after it."""
        lifetime = self._client()
        client = await lifetime.__aenter__()
        try:
            source = await open_(self._sdk(client))
        except BaseException:
            await lifetime.__aexit__(None, None, None)
            raise

        async def close() -> None:
            await lifetime.__aexit__(None, None, None)

        return _OwnedStream(source, close)


def configured_transport(
    *,
    api_key: str,
    protect_storage_credentials: bool = False,
    clients: GeminiClients | None = None,
    dispatch_check: DispatchCheck | None = None,
) -> Transport:
    """Each call owns its SDK client, unless the process's `clients` hold one calls share."""
    if not api_key.strip():
        raise ValueError("explicit Gemini credential is required")
    return _ConfiguredTransport(
        api_key,
        protect_storage_credentials=protect_storage_credentials,
        clients=clients,
        dispatch_check=dispatch_check,
    )


class _ConfiguredCatalogTransport(_ConfiguredTransport):
    async def create_agent(self, definition: Mapping[str, JsonValue]) -> Object:
        async with self._client() as client:
            return await SDKAgentCatalogTransport(client).create_agent(definition)

    async def get_agent(self, id_: str) -> Object:
        async with self._client() as client:
            return await SDKAgentCatalogTransport(client).get_agent(id_)


class _ConfiguredCompletions(_ConfiguredTransport):
    def __init__(self, api_key: str, *, timeout_s: float = 60) -> None:
        super().__init__(api_key)
        self._timeout_s = timeout_s

    async def complete(
        self,
        scope: Scope,
        model: str,
        system: str,
        prompt: str,
        max_tokens: int,
        effort: CompletionEffort | None = None,
    ) -> CompletionResult:
        from mux.drivers.gemini.completions import GeminiCompletions

        async with self._client(timeout_s=self._timeout_s) as client:
            completions = GeminiCompletions(client)
            return await completions.complete(scope, model, system, prompt, max_tokens, effort)


def configured_completions(*, api_key: str, timeout_s: float = 60) -> Completions:
    """Side-call completions on a deployment key; each call owns its client."""
    if not api_key.strip():
        raise ValueError("explicit Gemini credential is required")
    return _ConfiguredCompletions(api_key, timeout_s=timeout_s)


def configured_catalog_transport(
    *, api_key: str, clients: GeminiClients | None = None
) -> AgentCatalogTransport:
    if not api_key.strip():
        raise ValueError("explicit Gemini credential is required")
    return _ConfiguredCatalogTransport(api_key, clients=clients)


def downscoped_storage_token(
    *,
    token: str,
    expires_at: datetime,
    retained_until: datetime,
    bucket: str,
    prefix: str,
    sources: tuple[str, ...],
) -> str:
    """Exchange explicit source authority for one read-only bucket/prefix CAB.

    The source bearer is used only at Google's STS edge, never at the sandbox
    edge. No ambient credentials, refresh-token grant, redirect or retry exists.
    """
    from google.auth import downscoped
    from google.auth.transport import Request, Response
    from google.oauth2.credentials import Credentials

    from mux.drivers.gemini.mcp_auth import credential
    from mux.errors import ProviderError

    try:
        if (
            not re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", bucket)
            or not re.fullmatch(r"[A-Za-z0-9._/-]+/", prefix)
            or prefix.startswith("/")
            or any(part in ("", ".", "..") for part in prefix[:-1].split("/"))
            or not sources
            or any(not source.startswith(f"gs://{bucket}/{prefix}") for source in sources)
            or prefix
            != posixpath.commonpath([urlsplit(source).path.strip("/") for source in sources]) + "/"
        ):
            raise ValueError("invalid storage credential boundary")
        expression = (
            f"resource.name.startsWith('projects/_/buckets/{bucket}/objects/{prefix}') || "
            "api.getAttribute('storage.googleapis.com/objectListPrefix', '')"
            f".startsWith('{prefix}')"
        )
        boundary = downscoped.CredentialAccessBoundary(
            rules=[
                downscoped.AccessBoundaryRule(
                    available_resource=f"//storage.googleapis.com/projects/_/buckets/{bucket}",
                    available_permissions=["inRole:roles/storage.objectViewer"],
                    availability_condition=downscoped.AvailabilityCondition(expression=expression),
                )
            ]
        )
        expiry = expires_at.astimezone(UTC).replace(tzinfo=None)

        def explicit_source(
            _request: Request, scopes: Sequence[str] | None = None
        ) -> tuple[str, datetime]:
            return token, expiry

        source = Credentials(token=token, expiry=expiry, refresh_handler=explicit_source)

        class ScopedCredential(Protocol):
            token: object
            expiry: object

            def refresh(self, request: Request) -> None: ...

        restricted = cast(
            ScopedCredential,
            downscoped.Credentials(source_credentials=source, credential_access_boundary=boundary),
        )

        class Result(Response):
            def __init__(self, response: httpx.Response) -> None:
                self.response = response

            @property
            def status(self) -> int:
                return self.response.status_code

            @property
            def headers(self) -> Mapping[str, str]:
                return self.response.headers

            @property
            def data(self) -> bytes:
                return self.response.content

        class Exchange(Request):
            def __init__(self, client: httpx.Client) -> None:
                self.client, self.used = client, False

            def __call__(
                self,
                url: str,
                method: str = "GET",
                body: bytes | None = None,
                headers: Mapping[str, str] | None = None,
                timeout: float | None = None,
                **kwargs: object,
            ) -> Response:
                if (
                    self.used
                    or method != "POST"
                    or url != "https://sts.googleapis.com/v1/token"
                    or kwargs
                ):
                    raise ValueError("unsupported credential exchange")
                self.used = True
                return Result(
                    self.client.request(
                        method, url, content=body, headers=headers, follow_redirects=False
                    )
                )

        with httpx.Client(
            trust_env=False, timeout=15.0, verify=isolated_ssl_context(), proxy=None
        ) as client:
            restricted.refresh(Exchange(client))
        result = credential(restricted.token)
        actual_expiry = restricted.expiry
        if (
            result == token
            or not isinstance(actual_expiry, datetime)
            or min(actual_expiry.replace(tzinfo=UTC), expires_at)
            <= retained_until + timedelta(seconds=30)
        ):
            raise ValueError("invalid downscoped credential lifetime")
        return result
    except Exception:
        raise ProviderError(
            "permission", retryable=False, native_code="gcs_downscoping_failed"
        ) from None
