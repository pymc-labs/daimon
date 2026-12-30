"""Caller-owned MCP vaults created only for an authorized native session request."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from pydantic import JsonValue

from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.resources import CredentialBinding, MCPConnection, ProviderBinding
from mux.drivers.openai._common import Context, objects, text
from mux.drivers.openai.mcp_auth import MCPSecretResolver, decode, non_mcp_tool, tool
from mux.drivers.openai.transport import Object, suppress_mcp_error_details
from mux.drivers.openai.vaults import OpenAIVaults, SecretResolver
from mux.errors import ProviderError, ScopeViolation

VAULT = "mcp_vault"
NAME = "mcp_vault_name"
CREDENTIAL = "mcp_vault_credential"


@dataclass(frozen=True)
class SessionMCPVault:
    vault: ResourceRef
    name: str
    credential_id: str | None = None
    # This request's bearers, so its provider errors can be masked; never persisted.
    secrets: tuple[str, ...] = field(default=(), repr=False, compare=False)

    def refs(self) -> dict[str, str]:
        return {
            VAULT: self.vault.id,
            NAME: self.name,
            **({CREDENTIAL: self.credential_id} if self.credential_id else {}),
        }

    async def delete(self, context: Context, scope: Scope, *, key: str) -> None:
        port = _port(context, scope, {self.vault.id})
        # Wiped unless this request made the vault: an older one holds unknown bearers.
        with suppress_mcp_error_details(self.secrets or None):
            actual = await port.retrieve(scope, self.vault)
            if actual.name != self.name:
                raise ScopeViolation(self.vault.id, "session MCP vault identity changed")
            await port.delete(scope, self.vault, key=key)

    async def cleanup_after(
        self, context: Context, scope: Scope, error: BaseException, *, key: str
    ) -> None:
        try:
            await self.delete(context, scope, key=key)
        except BaseException as cleanup:
            # Do not replace the triggering failure or attach a provider body.
            error.add_note(
                f"MCP vault cleanup failed ({type(cleanup).__name__}); "
                f"manual cleanup required for owned vault {self.vault.id}"
            )

    def retained(self, error: BaseException) -> None:
        error.add_note(
            f"Owned MCP vault {self.vault.id} remains allocated; manual provider cleanup "
            "is required after resolving the session outcome. No automatic reconciler exists."
        )


def _port(
    context: Context, scope: Scope, owned: set[str], resolver: SecretResolver | None = None
) -> OpenAIVaults:
    # This private child grant derives from the already-authorized session create.
    # No inventory ID/name grants access: only this request's native ACK is added.
    private = Context(
        context.transport,
        context.account_scope_id,
        context.profile_id,
        lambda candidate, kind, identity: (
            candidate == scope and kind == "vault" and (identity is None or identity in owned)
        ),
    )
    return OpenAIVaults(private, resolver)


def from_binding(
    context: Context, scope: Scope, binding: ProviderBinding | None
) -> SessionMCPVault | None:
    if binding is None or VAULT not in binding.native_refs:
        return None
    if (
        binding.thread.channel.tenant_id != scope.tenant_id
        # An account-less binding is a shared thread's, run as its owner (its id).
        or (binding.legacy_account_id or binding.id) != scope.account_id
        or binding.provider != "openai"
        or binding.profile != context.profile_id
    ):
        raise ScopeViolation(binding.id, "session MCP vault has a foreign owner")
    return SessionMCPVault(
        context.ref(scope, "vault", text(binding.native_refs[VAULT])),
        text(binding.native_refs[NAME]),
        binding.native_refs.get(CREDENTIAL),
    )


def valid_secret(value: object) -> str:
    if not isinstance(value, str) or not value or "\r" in value or "\n" in value:
        raise ProviderError("permission", retryable=False, native_code="mcp_secret_unavailable")
    return value


async def prepare(
    context: Context,
    scope: Scope,
    agent: Object,
    resolver: MCPSecretResolver | None,
    *,
    key: str,
    vaults_attached: bool,
) -> tuple[list[JsonValue] | None, SessionMCPVault | None]:
    connections = decode(agent, context)
    if not connections:
        return None, None
    if resolver is None:
        raise context.missing_capability_error("host_mcp_secret_resolver")
    if vaults_attached:
        raise context.missing_capability_error("mixed_mcp_authentication")
    if scope.is_platform or scope.is_legacy_host_authorized:
        raise context.missing_capability_error("caller_scoped_mcp_vault")
    secrets = [await _secret(resolver, scope, c) for c in connections]
    # Validate every copied tool before allocating any provider-held credential.
    tools: list[JsonValue] = [
        non_mcp_tool(value) for value in objects(agent["tools"]) if value.get("type") != "mcp"
    ]
    expected = [tool(c, context) for c in connections]
    owned: set[str] = set()
    digest = hashlib.sha256(f"{scope.tenant_id}\0{scope.account_id}\0{key}".encode()).hexdigest()
    name = "mux-session-mcp-" + digest
    with suppress_mcp_error_details(secrets):
        try:
            vault = await _port(context, scope, owned).create(scope, name, key=key + ":mcp-vault")
        except BaseException as error:
            error.add_note(
                f"MCP vault creation has no usable ACK; verify native inventory for {name} "
                "before retrying. No automatic allocation reconciler exists."
            )
            raise
        owned.add(vault.ref.id)
        managed = SessionMCPVault(vault.ref, name, secrets=tuple(secrets))
        ids: list[str] = []
        try:
            for index, (connection, secret) in enumerate(zip(connections, secrets, strict=True)):
                # One credential per destination: OpenAI binds each to one server URL.
                port = _port(context, scope, owned, _resolve(scope, connection, secret))
                credential = await port.put(
                    scope,
                    vault.ref,
                    CredentialBinding(
                        name=connection.name,
                        kind="static_bearer",
                        credential_ref=_reference(connection),
                        mcp_server_url=connection.url,
                    ),
                    expected=None,
                    key=key + ":mcp-credential" + (f":{index}" if index else ""),
                )
                ids.append(credential.id)
        except BaseException as error:
            # No session request has been sent, so deleting the child is safe.
            await managed.cleanup_after(context, scope, error, key=key + ":mcp-cleanup")
            raise
        managed = SessionMCPVault(vault.ref, name, ",".join(ids), tuple(secrets))
        for native, credential_id in zip(expected, ids, strict=True):
            tools.append({**native, "credential_id": credential_id, "connection_origin": "service"})
        return tools, managed


def _reference(connection: MCPConnection) -> str:
    if connection.credential_ref is None:
        raise ValueError("missing MCP credential reference")
    return connection.credential_ref


async def _secret(resolver: MCPSecretResolver, scope: Scope, connection: MCPConnection) -> str:
    """Resolve one destination's bearer; the host authorizes reference and URL together."""
    reference = _reference(connection)
    try:
        return valid_secret(await resolver(scope, reference, connection.url))
    except Exception:
        raise ProviderError(
            "permission", retryable=False, native_code="mcp_secret_unavailable"
        ) from None


def _resolve(scope: Scope, connection: MCPConnection, secret: str) -> SecretResolver:
    reference = _reference(connection)

    async def resolve(candidate: Scope, credential_ref: str) -> str:
        if candidate != scope or credential_ref != reference:
            raise ScopeViolation(credential_ref, "MCP credential has a foreign scope")
        return secret

    return resolve


async def rotate(
    context: Context,
    scope: Scope,
    managed: SessionMCPVault,
    agent: Object,
    resolver: MCPSecretResolver,
    *,
    key: str,
) -> None:
    """Write this turn's bearer into the session's own vault credential, in place.

    The session keeps the credential id it was created with; only its secret
    changes, so a per-turn credential serves every later turn of the session.
    """
    connections = decode(agent, context)
    ids = managed.credential_id.split(",") if managed.credential_id else []
    if not connections or len(ids) != len(connections):
        raise ValueError("session MCP vault credentials do not match the agent")
    if scope.is_platform or scope.is_legacy_host_authorized:
        raise context.missing_capability_error("caller_scoped_mcp_vault")
    secrets = [await _secret(resolver, scope, c) for c in connections]
    # Wiped: the vault may still echo an earlier turn's bearer, which this turn can't know.
    with suppress_mcp_error_details(None):
        actual = await _port(context, scope, {managed.vault.id}).retrieve(scope, managed.vault)
        if actual.name != managed.name:
            raise ScopeViolation(managed.vault.id, "session MCP vault identity changed")
        for index, (connection, secret, credential_id) in enumerate(
            zip(connections, secrets, ids, strict=True)
        ):
            port = _port(context, scope, {managed.vault.id}, _resolve(scope, connection, secret))
            await port.replace_secret(
                scope,
                managed.vault,
                credential_id,
                _reference(connection),
                key=key + (f":{index}" if index else ""),
            )
