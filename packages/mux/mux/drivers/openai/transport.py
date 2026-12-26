"""Documented Agents HTTP resources over the pinned SDK's public primitives."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Collection, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import IO, Literal, Protocol, cast
from urllib.parse import quote

import httpx
from openai import (
    APIConnectionError,
    APIError,
    APIStatusError,
    AsyncOpenAI,
    AsyncStream,
    RequestOptions,
)
from pydantic import JsonValue, TypeAdapter

from mux.contracts.errors import ProviderErrorCategory, bounded_retry_after
from mux.contracts.errors import redact_native_text as _redact
from mux.errors import ProviderError

Object = dict[str, JsonValue]
_OBJECT = TypeAdapter(Object)
Method = Literal["GET", "POST", "DELETE"]


def object_json(value: object) -> Object:
    return _OBJECT.validate_python(value, strict=True)


def segment(value: str) -> str:
    if not value:
        raise ValueError("empty resource identity")
    return quote(value, safe="")


class Transport(Protocol):
    async def request(
        self,
        method: Method,
        path: str,
        *,
        body: Object | None = None,
        query: Mapping[str, str | int] | None = None,
        key: str | None = None,
    ) -> Object: ...
    async def open_stream(self, path: str) -> AsyncIterator[Object]: ...
    async def multipart(
        self,
        path: str,
        *,
        files: tuple[tuple[str, str, bytes | IO[bytes], str], ...],
        fields: Mapping[str, str],
        key: str,
    ) -> Object: ...
    async def download(self, path: str) -> AsyncIterator[bytes]: ...


SKILL_ARCHIVE_BUSY = "skill_archive_concurrency_limit_exceeded"
"""A skill upload refused, not taken, while OpenAI checks as many archives as it does at once."""

NO_CREDIT = "insufficient_quota"
"""The key's prepaid credit or billing limit is spent; waiting does not bring it back."""

NATIVE_ERROR_CATEGORIES: dict[str, ProviderErrorCategory] = {
    "authentication_error": "auth",
    "permission_denied": "permission",
    "resource_not_found": "not_found",
    "invalid_request": "invalid_request",
    "rate_limit_exceeded": "rate_limited",
    "server_overloaded": "overloaded",
    "flex_unavailable": "overloaded",
    # A 429 for how many uploads OpenAI checks at once, not a rate limit on the key.
    SKILL_ARCHIVE_BUSY: "overloaded",
    "connection_failed": "transient_network",
    "request_timeout": "transient_network",
    "server_error": "upstream",
    "internal_error": "upstream",
}


def error_category(code: object) -> ProviderErrorCategory:
    return NATIVE_ERROR_CATEGORIES.get(code, "upstream") if isinstance(code, str) else "upstream"


# The MCP secrets of the flow in progress. An error is masked with them before anything
# else: a token pattern or the length limit could cut a secret into a piece too short to
# recognise afterwards.
_flow_secrets: ContextVar[frozenset[str]] = ContextVar("openai_mcp_secrets", default=frozenset())


def _native_error_details(error: APIStatusError) -> dict[str, str | None]:
    """Bounded diagnostics; raw bodies, bearer values and URLs never become facts."""
    body = error.body
    if not isinstance(body, dict):
        return {}
    body = cast(dict[str, object], body)
    candidate = body.get("error", body)
    if not isinstance(candidate, dict):
        return {}
    raw = cast(dict[str, object], candidate)
    secrets = set(_flow_secrets.get())
    try:
        request = error.response.request
        for name, value in request.headers.items():
            if name.lower() in ("authorization", "x-api-key", "cookie"):
                secrets.add(value)
                if value.lower().startswith("bearer "):
                    secrets.add(value[7:])

        def collect(value: object, private: bool = False) -> None:
            if isinstance(value, dict):
                for key, child in cast(dict[object, object], value).items():
                    collect(
                        child,
                        private
                        or any(
                            part in str(key).lower()
                            for part in (
                                "authorization",
                                "token",
                                "secret",
                                "password",
                                "api_key",
                                "headers",
                            )
                        ),
                    )
            elif isinstance(value, list):
                for child in cast(list[object], value):
                    collect(child, private)
            elif private and isinstance(value, str) and value:
                secrets.add(value)
                if value.lower().startswith("bearer "):
                    secrets.add(value[7:])

        if len(request.content) <= 1024 * 1024:
            collect(json.loads(request.content))
    except (RuntimeError, ValueError, httpx.RequestNotRead):
        pass

    return {
        "native_message": _redact(raw.get("message"), secrets),
        "native_error_code": _redact(raw.get("code"), secrets, identifier=True),
        "native_param": _redact(raw.get("param"), secrets, identifier=True),
    }


@contextmanager
def suppress_mcp_error_details(secrets: Collection[str] | None) -> Iterator[None]:
    """MCP errors can echo credentials from an earlier vault request: mask this
    flow's MCP secrets (and fragments) in the native fields. A flow on an existing
    vault (rotation, turns, deletes) can't know every bearer it held: None keeps nothing
    but our own constant for an account with no credit."""
    known = _flow_secrets.get() | frozenset(secrets or ())
    active = _flow_secrets.set(known)
    try:
        yield
    except ProviderError as error:
        if secrets is None:
            error.native_message = error.native_param = None
            error.native_error_code = NO_CREDIT if error.native_error_code == NO_CREDIT else None
        else:
            error.native_message = _redact(error.native_message, known)
            error.native_error_code = _redact(error.native_error_code, known, identifier=True)
            error.native_param = _redact(error.native_param, known, identifier=True)
        raise
    finally:
        _flow_secrets.reset(active)


def _retry_after(error: APIStatusError) -> float | None:
    """Seconds the 429 asks to wait: `retry-after-ms`, else `retry-after` in seconds."""
    for name, scale in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        try:
            return float(error.response.headers[name]) * scale
        except (KeyError, ValueError):
            continue
    return None


def provider_error(error: APIError | httpx.HTTPError) -> ProviderError:
    if isinstance(error, APIConnectionError | httpx.HTTPError):
        return ProviderError("transient_network", retryable=True)
    if not isinstance(error, APIStatusError):
        category = error_category(error.code or error.type)
        return ProviderError(
            category,
            retryable=category in ("rate_limited", "overloaded", "transient_network"),
            # The one code people are told about; any other stays out of the error.
            native_error_code=NO_CREDIT if error.code == NO_CREDIT else None,
        )
    status = error.status_code
    categories: dict[int, ProviderErrorCategory] = {
        400: "invalid_request",
        401: "auth",
        403: "permission",
        404: "not_found",
        408: "transient_network",
        409: "conflict",
        422: "invalid_request",
        429: "rate_limited",
        503: "overloaded",
    }
    category = categories.get(status, "upstream")
    # Keep only bounded/redacted diagnostic fields; never retain the raw body.
    details = _native_error_details(error)
    code, asked = details.get("native_error_code"), _retry_after(error)
    archive_busy = code == SKILL_ARCHIVE_BUSY
    if archive_busy:
        category = error_category(code)
    # A spent billing quota never refills, so it names no wait; a busy archive check is
    # over in seconds, so it names only a wait OpenAI asked for.
    waits = status == 429 and code != NO_CREDIT and not (archive_busy and asked is None)
    return ProviderError(
        category,
        retryable=status in (408, 429) or status >= 500,
        native_code=str(status),
        retry_after_s=bounded_retry_after(asked) if waits else None,
        **details,
    )


class _Stream(AsyncIterator[Object]):
    def __init__(self, source: AsyncStream[Object]) -> None:
        self._source = source
        self._iterator = source.__aiter__()
        self._closed = False

    def __aiter__(self) -> _Stream:
        return self

    async def __anext__(self) -> Object:
        if self._closed:
            raise StopAsyncIteration
        try:
            return object_json(await self._iterator.__anext__())
        except (APIConnectionError, APIError, APIStatusError, httpx.HTTPError) as error:
            await self.aclose()
            raise provider_error(error) from None
        except (ValueError, TypeError):
            await self.aclose()
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_event"
            ) from None
        except BaseException:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            await self._source.close()


class SDKTransport:
    """Private SDK ownership; no automatic retries of uncertain mutations.

    SDK 2.54 does not include generated beta.agents bindings. These public
    HTTP methods invoke the documented Agents API, never Responses or Agents SDK.
    The injected client remains owned by its creator; streams close independently.
    """

    def __init__(self, client: AsyncOpenAI) -> None:
        self._client = client.with_options(max_retries=0)

    async def request(
        self,
        method: Method,
        path: str,
        *,
        body: Object | None = None,
        query: Mapping[str, str | int] | None = None,
        key: str | None = None,
    ) -> Object:
        headers = {"OpenAI-Beta": "agents=v1"}
        if key is not None:
            headers["Idempotency-Key"] = key
        options: RequestOptions = {
            "headers": headers,
            "params": dict(query or {}),
        }
        try:
            if method == "POST":
                response = await self._client.post(
                    path, cast_to=httpx.Response, body=body, options=options
                )
            elif method == "DELETE":
                response = await self._client.delete(path, cast_to=httpx.Response, options=options)
            else:
                response = await self._client.get(path, cast_to=httpx.Response, options=options)
            if not response.content:
                return {}
            return object_json(response.json())
        except (APIConnectionError, APIError, APIStatusError, httpx.HTTPError) as error:
            raise provider_error(error) from None
        except (ValueError, TypeError):
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_response"
            ) from None

    async def open_stream(self, path: str) -> AsyncIterator[Object]:
        try:
            source = await self._client.get(
                path,
                cast_to=Object,
                stream=True,
                stream_cls=AsyncStream[Object],
                options={
                    "headers": {"OpenAI-Beta": "agents=v1", "Accept": "text/event-stream"},
                    "params": {"stream": "true"},
                },
            )
            return _Stream(source)
        except (APIConnectionError, APIError, APIStatusError, httpx.HTTPError) as error:
            raise provider_error(error) from None

    async def multipart(
        self,
        path: str,
        *,
        files: tuple[tuple[str, str, bytes | IO[bytes], str], ...],
        fields: Mapping[str, str],
        key: str,
    ) -> Object:
        try:
            response = await self._client.post(
                path,
                cast_to=httpx.Response,
                body=dict(fields),
                files=[
                    (field, (name, data, media_type)) for field, name, data, media_type in files
                ],
                options={
                    "headers": {
                        "OpenAI-Beta": "agents=v1",
                        "Content-Type": "multipart/form-data",
                        "Idempotency-Key": key,
                    }
                },
            )
            return object_json(response.json())
        except (APIError, httpx.HTTPError) as error:
            raise provider_error(error) from None
        except (ValueError, TypeError):
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_response"
            ) from None

    async def download(self, path: str) -> AsyncIterator[bytes]:
        try:
            # cast_to=httpx.Response retains the raw streamed binary response;
            # the installed public SDK path is checked by offline HTTP tests.
            response: object = await self._client.get(
                path,
                cast_to=httpx.Response,
                stream=True,
                stream_cls=AsyncStream[bytes],
                options={"headers": {"OpenAI-Beta": "agents=v1"}},
            )
            if not isinstance(response, httpx.Response):
                raise ProviderError(
                    "upstream", retryable=False, native_code="invalid_binary_response"
                )
            return _Bytes(response)
        except (APIError, httpx.HTTPError) as error:
            raise provider_error(error) from None


class _Bytes(AsyncIterator[bytes]):
    def __init__(self, response: httpx.Response) -> None:
        self._response = response
        self._iterator = response.aiter_bytes(chunk_size=65536)
        self._closed = False

    def __aiter__(self) -> _Bytes:
        return self

    async def __anext__(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        try:
            return await self._iterator.__anext__()
        except httpx.HTTPError as error:
            await self.aclose()
            raise provider_error(error) from None
        except BaseException:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            await self._response.aclose()
