"""OAuth providers bound to a single configured personal resource."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Literal, cast
from urllib.parse import ParseResult, urlparse, urlsplit, urlunparse
from uuid import UUID

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
from authlib.jose.errors import JoseError
from daimon.adapters.mcp.hub.claims import (
    decode_personal_claims,
    has_controls,
    valid_platform_user_id,
    valid_workspace_id,
    workspace_name,
)
from daimon.adapters.mcp.hub.identity import HubIdentity
from daimon.core.config import SignedServerName
from daimon.core.db import read_only_snapshot
from daimon.core.door_registration import personal_root
from daimon.core.hub_identity import HubTenant
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.tenants import get_tenant, list_tenants_by_platform
from daimon.core.stores.workspace_members import list_member_tenant_ids, list_synced
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.oauth_proxy import OAuthProxy
from key_value.aio.protocols import AsyncKeyValue
from pydantic import AnyHttpUrl, TypeAdapter, ValidationError
from sqlalchemy.exc import MultipleResultsFound, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.datastructures import UploadFile
from starlette.exceptions import HTTPException
from starlette.formparsers import MultiPartException
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route
from starlette.types import Message, Receive, Scope, Send

from mcp.server.auth.provider import (
    AuthorizationErrorCode,
    AuthorizationParams,
    AuthorizeError,
    RefreshToken,
    TokenError,
)
from mcp.server.auth.routes import cors_middleware
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

HubPlatform = Literal["discord", "slack"]
Sessions = async_sessionmaker[AsyncSession]

_METADATA_PATH = "/.well-known/oauth-protected-resource"
_SIGNED_SERVER_NAME: TypeAdapter[str] = TypeAdapter(SignedServerName)
_HTTP_URL = TypeAdapter(AnyHttpUrl)
_TARGET_DESCRIPTION = "Resource does not match this server"
_TRANSACTION_ERROR = (
    "Invalid or expired authorization transaction. Please try authenticating again."
)
_LOGIN_ERROR = "Sign in to Daimon again."
_BEARER_ERROR = "Sign in to Daimon again, or reconnect with your personal key."
_WORKSPACE_ERROR = "You don’t have access to company data in this team."
_OPERATION_ERROR = "Daimon can’t check your access right now. Try again later."
_ASSEMBLY_ERROR = "personal OAuth assembly mismatch"


class IdentityUnavailable(Exception):
    pass


_OPERATION_ERRORS = (
    SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    OSError,
    IdentityUnavailable,
)

_bearer_errors: ContextVar[list[Response] | None] = ContextVar(
    "personal_bearer_errors", default=None
)


_DISCORD_REFUSALS = (50026, 50025, 50014, 40001)
_SLACK_REFUSALS = (
    "account_inactive",
    "invalid_auth",
    "missing_scope",
    "no_permission",
    "not_allowed_token_type",
    "team_access_not_granted",
    "token_expired",
    "token_revoked",
)


async def personal_identity_response[T](
    platform: HubPlatform,
    request: Awaitable[httpx.Response],
    decode: Callable[[object], T],
) -> T | None:
    try:
        try:
            response = await request
        except httpx.HTTPStatusError as exc:
            response = exc.response

        status = response.status_code
        if status not in (200, 401, 403):
            raise IdentityUnavailable
        body: object = response.json()
        if platform == "discord":
            if status == 200:
                return decode(body)
            if not isinstance(body, Mapping):
                raise IdentityUnavailable
            error = cast("Mapping[str, object]", body)
            code, message = error.get("code"), error.get("message")
            if (
                type(code) is int
                and (
                    code in _DISCORD_REFUSALS
                    or (status == 401 and code not in (40002, 50001, 50013))
                )
                and isinstance(message, str)
                and message.strip()
            ):
                return None
            raise IdentityUnavailable

        if not isinstance(body, Mapping):
            raise IdentityUnavailable
        proof = cast("Mapping[str, object]", body)
        if proof.get("ok") is False and proof.get("error") in _SLACK_REFUSALS:
            return None
        if status != 200 or proof.get("ok") is not True or "error" in proof:
            raise IdentityUnavailable
        return decode(proof)
    except (httpx.HTTPError, OSError, ValueError, RecursionError, IdentityUnavailable):
        errors = _bearer_errors.get()
        if errors is not None:
            errors.append(PlainTextResponse(_OPERATION_ERROR, status_code=503))
        raise IdentityUnavailable from None


@dataclass(frozen=True, slots=True)
class PersonalResource:
    platform: HubPlatform
    workspace_id: str
    server: str
    url: str

    @property
    def mcp_path(self) -> str:
        return f"/mcp-identity/{self.workspace_id}/{self.server}"

    @property
    def metadata_url(self) -> str:
        parsed = urlsplit(self.url)
        return f"{parsed.scheme}://{parsed.netloc}{_METADATA_PATH}{parsed.path}"


@dataclass(frozen=True, slots=True)
class PersonalLogin:
    resource: PersonalResource
    platform_user_id: str
    tenant: HubTenant
    principal_id: UUID


def configured_root(app_root_url: object, platform: HubPlatform) -> str:
    if platform not in ("discord", "slack"):
        raise ValueError("invalid personal resource")
    return personal_root(app_root_url)


def _valid_server(server: object) -> bool:
    try:
        _SIGNED_SERVER_NAME.validate_python(server, strict=True)
    except ValidationError:
        return False
    return True


def personal_resource(
    app_root_url: str, platform: HubPlatform, workspace_id: str, server: str
) -> PersonalResource:
    root = configured_root(app_root_url, platform)
    if not valid_workspace_id(workspace_id) or not _valid_server(server):
        raise ValueError("invalid personal resource")
    return PersonalResource(
        platform, workspace_id, server, f"{root}/{platform}/mcp-identity/{workspace_id}/{server}"
    )


def select_workspace(identity: HubIdentity, resource: PersonalResource) -> HubTenant | None:
    if identity.platform != resource.platform:
        return None
    matching = [
        tenant for tenant in identity.tenants if tenant.workspace_id == resource.workspace_id
    ]
    if len(matching) != 1:
        return None
    selected = matching[0]
    if any(
        tenant.workspace_id != selected.workspace_id
        and (tenant.tenant_id == selected.tenant_id or tenant.account_id == selected.account_id)
        for tenant in identity.tenants
    ):
        return None
    return selected


async def current_personal_login(
    session: AsyncSession, resource: PersonalResource, identity: HubIdentity
) -> PersonalLogin | None:
    selected = select_workspace(identity, resource)
    if len(identity.tenants) != 1 or selected is None:
        return None
    tenant = await get_tenant(session, selected.tenant_id)
    if (
        tenant is None
        or tenant.id != selected.tenant_id
        or tenant.platform != resource.platform
        or tenant.external_id != resource.workspace_id
        or tenant.provision_status != "ready"
        or tenant.archived_at is not None
        or tenant.retired_at is not None
    ):
        return None
    principal = await find_platform_principal(
        session,
        tenant_id=tenant.id,
        platform=resource.platform,
        external_id=identity.platform_user_id,
    )
    if (
        principal is None
        or principal.account_id != selected.account_id
        or principal.foreign_home_id is not None
    ):
        return None
    try:
        account = await get_account_with_tenant(session, account_id=selected.account_id)
    except MultipleResultsFound:
        return None
    if (
        account is None
        or account.account_id != selected.account_id
        or account.tenant_id != tenant.id
        or account.platform != resource.platform
        or account.external_id != resource.workspace_id
        or account.platform_user_id != identity.platform_user_id
        or account.foreign_home_id is not None
    ):
        return None
    tenant_ids = (tenant.id,)
    synced = await list_synced(session, tenant_ids=tenant_ids)
    members = await list_member_tenant_ids(
        session, tenant_ids=tenant_ids, platform_user_id=identity.platform_user_id
    )
    if tenant.id in synced and tenant.id not in members:
        return None
    return PersonalLogin(resource, identity.platform_user_id, selected, principal.id)


async def personal_login_for_grant(
    sessions: Sessions,
    resource: PersonalResource,
    *,
    platform_user_id: str,
    workspaces: Sequence[tuple[str, object]],
    previous: HubIdentity | None,
) -> HubIdentity | None:
    if not valid_platform_user_id(platform_user_id):
        return None
    proven = [name for workspace, name in workspaces if workspace == resource.workspace_id]
    if len(proven) != 1:
        return None

    original = None
    if previous is None:
        candidates = [
            tenant.id
            for tenant in await list_tenants_by_platform(sessions, platform=resource.platform)
            if tenant.external_id == resource.workspace_id
        ]
        if len(candidates) != 1:
            return None
        tenant_id = candidates[0]
    else:
        original = select_workspace(previous, resource)
        if original is None or previous.platform_user_id != platform_user_id:
            return None
        tenant_id = original.tenant_id

    async with read_only_snapshot(sessions) as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            return None
        principal = await find_platform_principal(
            session, tenant_id=tenant.id, platform=resource.platform, external_id=platform_user_id
        )
        if principal is None:
            return None
        selected = HubTenant(
            tenant_id=tenant.id,
            account_id=principal.account_id,
            workspace_id=resource.workspace_id,
            workspace_name=workspace_name(proven[0], resource.workspace_id),
        )
        identity = HubIdentity(
            platform=resource.platform, platform_user_id=platform_user_id, tenants=(selected,)
        )
        if await current_personal_login(session, resource, identity) is None:
            return None
        if original is not None and (selected.tenant_id, selected.account_id) != (
            original.tenant_id,
            original.account_id,
        ):
            return None
        return identity


@dataclass(frozen=True, slots=True)
class PersonalBinding:
    resource: PersonalResource
    ordinary: OAuthProxy
    sessions: Sessions


_refresh_identity: ContextVar[HubIdentity | None] = ContextVar(
    "hub_personal_refresh_identity", default=None
)


def previous_refresh_identity() -> HubIdentity | None:
    return _refresh_identity.get()


async def refresh_personal(
    proxy: OAuthProxy,
    binding: PersonalBinding,
    client: OAuthClientInformationFull,
    refresh_token: RefreshToken,
    scopes: list[str],
    exchange: Callable[
        [OAuthClientInformationFull, RefreshToken, list[str]], Awaitable[OAuthToken]
    ],
) -> OAuthToken:
    try:
        payload = proxy.jwt_issuer.verify_token(refresh_token.token, expected_token_use="refresh")
    except JoseError:
        raise TokenError("invalid_grant", _LOGIN_ERROR) from None
    previous = decode_personal_claims(payload)
    if previous is None or not client.client_id or payload.get("client_id") != client.client_id:
        raise TokenError("invalid_grant", _LOGIN_ERROR)
    async with read_only_snapshot(binding.sessions) as session:
        current = await current_personal_login(session, binding.resource, previous)
    if current is None:
        raise TokenError("invalid_grant", _LOGIN_ERROR)
    context = _refresh_identity.set(previous)
    try:
        return await exchange(client, refresh_token, scopes)
    finally:
        _refresh_identity.reset(context)


class BindableHubOAuthProxy(OAuthProxy):
    """Use the ordinary registered client with the bound proxy's own grants."""

    _personal_binding: PersonalBinding | None = None

    def bind_personal(self, binding: PersonalBinding) -> None:
        if self._personal_binding is not None:
            raise RuntimeError("personal resource already bound")
        self._personal_binding = binding

    @property
    def personal_binding(self) -> PersonalBinding | None:
        return self._personal_binding

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        if self._personal_binding is not None:
            return await self._personal_binding.ordinary.get_client(client_id)
        return await super().get_client(client_id)

    async def authorize(
        self, client: OAuthClientInformationFull, params: AuthorizationParams
    ) -> str:
        if self._personal_binding is not None:
            if params.resource != self._personal_binding.resource.url:
                # The SDK omits RFC 8707's error from its type.
                raise AuthorizeError(
                    error=cast(AuthorizationErrorCode, "invalid_target"),
                    error_description=_TARGET_DESCRIPTION,
                )
            params = params.model_copy(update={"resource": None})
        return await super().authorize(client, params)

    async def load_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: str
    ) -> RefreshToken | None:
        loaded = await super().load_refresh_token(client, refresh_token)
        if loaded is not None and self._personal_binding is not None:
            try:
                payload = self.jwt_issuer.verify_token(refresh_token, expected_token_use="refresh")
            except JoseError:
                return None
            if not client.client_id or payload.get("client_id") != client.client_id:
                return None
        return loaded

    async def exchange_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: RefreshToken, scopes: list[str]
    ) -> OAuthToken:
        if self._personal_binding is None:
            return await super().exchange_refresh_token(client, refresh_token, scopes)
        return await refresh_personal(
            self,
            self._personal_binding,
            client,
            refresh_token,
            scopes,
            super().exchange_refresh_token,
        )


@dataclass(frozen=True, slots=True)
class PersonalProvider:
    resource: PersonalResource
    proxy: OAuthProxy
    storage: AsyncKeyValue
    routes: tuple[Route, ...]


def ordinary_resource_matches(supplied: str, configured: str) -> bool:
    if supplied != supplied.strip() or has_controls(supplied):
        return False
    try:
        parsed = urlparse(supplied)
        _HTTP_URL.validate_python(supplied)
        if parsed.username is not None or parsed.netloc.endswith(":") or parsed.port == 0:
            return False
    except ValueError:
        return False
    expected = urlparse(configured)
    if expected.query:
        return supplied.rstrip("/") == configured.rstrip("/")

    def ordinary_address(url: ParseResult) -> str:
        return urlunparse((url.scheme, url.netloc, url.path.rstrip("/"), "", "", ""))

    return ordinary_address(parsed) == ordinary_address(expected)


def resource_provider(
    ordinary: OAuthProxy, providers: Mapping[str, PersonalProvider], values: Sequence[str]
) -> OAuthProxy:
    if not values:
        return ordinary
    supplied = cast(object, values[0])
    if len(values) != 1 or not isinstance(supplied, str) or not supplied:
        raise ValueError("invalid_target")
    matched = providers.get(supplied)
    if matched is not None:
        return matched.proxy
    if ordinary_resource_matches(supplied, ordinary.jwt_issuer.audience):
        return ordinary
    raise ValueError("invalid_target")


class _TransactionConflict(Exception):
    pass


class _OAuthUnavailable(Exception):
    pass


async def transaction_provider(
    providers: Sequence[PersonalProvider], txn_id: str
) -> PersonalProvider | None:
    matched = None
    for provider in providers:
        try:
            transaction = await provider.storage.get(txn_id, collection="mcp-oauth-transactions")
        except Exception:
            # The storage boundary can surface failures from either the driver or its wrappers.
            raise _OAuthUnavailable from None
        if transaction is not None:
            if matched is not None:
                raise _TransactionConflict
            matched = provider
    return matched


def revocation_provider(
    ordinary: OAuthProxy, providers: Sequence[PersonalProvider], token: str
) -> OAuthProxy:
    owners: list[OAuthProxy] = []
    for proxy in (ordinary, *(entry.proxy for entry in providers)):
        for use in ("refresh", "access"):
            try:
                proxy.jwt_issuer.verify_token(token, expected_token_use=use)
            except JoseError:
                continue
            owners.append(proxy)
            break
    if len(owners) > 1:
        raise _OAuthUnavailable
    return owners[0] if owners else ordinary


def _expiry_from_verified_claims(
    resource: PersonalResource, claims: Mapping[str, object]
) -> datetime | None:
    exp = claims.get("exp")
    if claims.get("aud") != resource.url or type(exp) is not int:
        return None
    try:
        return datetime.fromtimestamp(exp, UTC)
    except (OSError, OverflowError, ValueError):
        return None


_ROUTE_METHODS = {
    "/authorize": {"GET", "HEAD", "POST"},
    "/token": {"POST", "OPTIONS"},
    "/consent": {"GET", "HEAD", "POST"},
    "/auth/callback": {"GET", "HEAD"},
}


class PersonalOAuth:
    def __init__(
        self, *, platform: HubPlatform, ordinary: OAuthProxy, providers: Sequence[PersonalProvider]
    ) -> None:
        ordinary_routes = ordinary.get_routes(mcp_path="/mcp")
        self._ordinary = ordinary
        self._providers = MappingProxyType({entry.resource.url: entry for entry in providers})
        if len(self._providers) != len(providers) or any(
            entry.resource.platform != platform for entry in providers
        ):
            raise RuntimeError(_ASSEMBLY_ERROR)
        self._discovery: tuple[Route, ...] = tuple(
            self._one_route(entry.routes, urlsplit(entry.resource.metadata_url).path)
            for entry in providers
        )
        wrapped = {*_ROUTE_METHODS, "/revoke"}
        replacements: list[Route] = []
        for path, methods in _ROUTE_METHODS.items():
            if self._one_route(ordinary_routes, path).methods != methods:
                raise RuntimeError(_ASSEMBLY_ERROR)
        ordinary_revocation = [route for route in ordinary_routes if route.path == "/revoke"]
        if len(ordinary_revocation) > 1:
            raise RuntimeError(_ASSEMBLY_ERROR)
        for entry in providers:
            revocation = [route for route in entry.routes if route.path == "/revoke"]
            if len(revocation) != len(ordinary_revocation):
                raise RuntimeError(_ASSEMBLY_ERROR)
        for ordinary_route in ordinary_routes:
            if ordinary_route.path in wrapped:
                equivalents = {ordinary: ordinary_route}
                for entry in providers:
                    route = self._one_route(entry.routes, ordinary_route.path)
                    if route.methods != ordinary_route.methods:
                        raise RuntimeError(_ASSEMBLY_ERROR)
                    equivalents[entry.proxy] = route
                replacements.append(
                    _OAuthRoute(ordinary_route, equivalents, self._select_route_provider)
                )
        self._routes = tuple(replacements)

    @staticmethod
    def _one_route(routes: Sequence[Route], path: str) -> Route:
        matching = [route for route in routes if route.path == path]
        if len(matching) != 1:
            raise RuntimeError(_ASSEMBLY_ERROR)
        return matching[0]

    def discovery_routes(self) -> list[Route]:
        return list(self._discovery)

    def oauth_routes(self) -> list[Route]:
        return list(self._routes)

    def _bound_provider(self, resource: PersonalResource) -> PersonalProvider | None:
        configured = self._providers.get(resource.url)
        if configured is None or configured.resource != resource:
            return None
        return configured

    def challenge(self, resource: PersonalResource) -> str:
        if self._bound_provider(resource) is None:
            raise KeyError("unknown personal resource")
        return f'Bearer resource_metadata="{resource.metadata_url}"'

    async def authenticate(
        self, resource: PersonalResource, token: str
    ) -> PersonalLogin | Response:
        provider = self._bound_provider(resource)
        if provider is None:
            return Response(status_code=404)
        unauthorized = PlainTextResponse(
            _BEARER_ERROR, status_code=401, headers={"WWW-Authenticate": self.challenge(resource)}
        )
        try:
            errors: list[Response] = []
            context = _bearer_errors.set(errors)
            try:
                access = await provider.proxy.load_access_token(token) if token else None
            finally:
                _bearer_errors.reset(context)
            if errors:
                return errors[0]
            if not isinstance(access, AccessToken):
                return unauthorized
            identity = decode_personal_claims(access.claims)
            if identity is None or select_workspace(identity, resource) is None:
                return unauthorized
            if resource.platform == "slack" and (
                access.claims.get("team_id") != resource.workspace_id
                or access.claims.get("sub") != identity.platform_user_id
            ):
                return unauthorized
            proxy = cast(BindableHubOAuthProxy, provider.proxy)
            binding = proxy.personal_binding
            if binding is None:
                raise RuntimeError(_ASSEMBLY_ERROR)
            async with read_only_snapshot(binding.sessions) as session:
                login = await current_personal_login(session, resource, identity)
        except _OPERATION_ERRORS:
            return PlainTextResponse(_OPERATION_ERROR, status_code=503)
        if login is None:
            return PlainTextResponse(_WORKSPACE_ERROR, status_code=403)
        return login

    def access_expiry(self, resource: PersonalResource, token: str) -> datetime | None:
        """Read the signed expiry after authenticate succeeds for this resource and token."""
        provider = self._bound_provider(resource)
        if provider is None or not token:
            return None
        try:
            claims = provider.proxy.jwt_issuer.verify_token(token, expected_token_use="access")
        except (JoseError, KeyError, TypeError, ValueError, OverflowError, RecursionError):
            return None
        return _expiry_from_verified_claims(resource, claims)

    async def _select_route_provider(
        self, path: str, request: Request, fields: Sequence[str | UploadFile]
    ) -> OAuthProxy:
        if path in {"/authorize", "/token"}:
            if request.method == "POST" and "resource" in request.query_params:
                raise ValueError("invalid_target")
            return resource_provider(self._ordinary, self._providers, cast("Sequence[str]", fields))
        if path == "/revoke":
            if len(fields) == 1 and isinstance(fields[0], str) and fields[0]:
                return revocation_provider(
                    self._ordinary, tuple(self._providers.values()), fields[0]
                )
            return self._ordinary
        if len(fields) > 1:
            raise _TransactionConflict
        if not fields or not isinstance(fields[0], str) or not fields[0]:
            return self._ordinary
        matched = await transaction_provider(tuple(self._providers.values()), fields[0])
        return matched.proxy if matched is not None else self._ordinary


_ROUTE_FIELDS = {
    "/authorize": "resource",
    "/token": "resource",
    "/consent": "txn_id",
    "/auth/callback": "state",
    "/revoke": "token",
}


class _OAuthRoute(Route):
    def __init__(
        self,
        ordinary: Route,
        routes: Mapping[OAuthProxy, Route],
        select: Callable[[str, Request, Sequence[str | UploadFile]], Awaitable[OAuthProxy]],
    ) -> None:
        super().__init__(
            ordinary.path,
            ordinary.endpoint,
            methods=ordinary.methods,
            name=ordinary.name,
            include_in_schema=ordinary.include_in_schema,
        )
        self._ordinary = ordinary
        self._routes = MappingProxyType(dict(routes))
        self._select = select

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        if request.method not in {"GET", "HEAD", "POST"} or (
            self.path == "/revoke" and request.method != "POST"
        ):
            await self._ordinary.handle(scope, receive, send)
            return
        field = _ROUTE_FIELDS[self.path]
        if request.method == "POST":
            body = await request.body()
            sent = False

            async def replay() -> Message:
                nonlocal sent
                if sent:
                    return await receive()
                sent = True
                return {"type": "http.request", "body": body, "more_body": False}

            receive_request = replay
            try:
                async with request.form() as form:
                    fields = form.getlist(field)
            except (HTTPException, MultiPartException, ValueError):
                await self._ordinary.handle(scope, receive_request, send)
                return
            content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type not in {"application/x-www-form-urlencoded", "multipart/form-data"}:
                await self._ordinary.handle(scope, receive_request, send)
                return
        else:
            fields = request.query_params.getlist(field)
            receive_request = receive

        try:
            proxy = await self._select(self.path, request, fields)
        except ValueError:
            response = JSONResponse(
                {"error": "invalid_target", "error_description": _TARGET_DESCRIPTION},
                status_code=400,
            )
        except _TransactionConflict:
            response = PlainTextResponse(_TRANSACTION_ERROR, status_code=400)
        except _OAuthUnavailable:
            response = PlainTextResponse(_OPERATION_ERROR, status_code=503)
        else:
            route = self._routes[proxy]
            send_response = send
            if self.path == "/token" and route is not self._ordinary:
                start: Message | None = None
                chunks: list[Message] = []

                async def send_grant_response(message: Message) -> None:
                    nonlocal start
                    if message["type"] == "http.response.start" and message["status"] == 401:
                        start = message
                        return
                    if start is None or message["type"] != "http.response.body":
                        await send(message)
                        return
                    chunks.append(message)
                    if message.get("more_body", False):
                        return
                    try:
                        body: object = json.loads(
                            b"".join(chunk.get("body", b"") for chunk in chunks)
                        )
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        body = None
                    if (
                        isinstance(body, dict)
                        and cast("dict[str, object]", body).get("error") == "invalid_grant"
                    ):
                        start = {**start, "status": 400}
                    await send(start)
                    start = None
                    for chunk in chunks:
                        await send(chunk)
                    chunks.clear()

                send_response = send_grant_response
            try:
                await route.handle(scope, receive_request, send_response)
                return
            except (*_OPERATION_ERRORS, httpx.HTTPError):
                if route is self._ordinary:
                    raise
                response = PlainTextResponse(_OPERATION_ERROR, status_code=503)
        if self.path in {"/token", "/revoke"}:

            def error_response(_: Request) -> Response:
                return response

            await cors_middleware(error_response, ["POST", "OPTIONS"])(scope, receive_request, send)
        else:
            await response(scope, receive_request, send)
