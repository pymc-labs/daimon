"""Vault metadata and reference-only credential writes for the native extension."""

import hashlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Protocol, cast

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsVault
from anthropic.types.beta.vault_list_params import VaultListParams
from anthropic.types.beta.vaults.beta_managed_agents_credential import BetaManagedAgentsCredential
from anthropic.types.beta.vaults.credential_create_params import CredentialCreateParams
from anthropic.types.beta.vaults.credential_update_params import CredentialUpdateParams
from pydantic import BaseModel, JsonValue

from mux.contracts.ids import Page, PageRequest, ResourceRef, Revision, Scope
from mux.contracts.ports import Vaults as CoreVaults
from mux.contracts.receipts import DeletionReceipt, Operation
from mux.contracts.resources import CredentialBinding, CredentialInfo, Vault
from mux.drivers.anthropic.credential_schemas import CredentialCreate, CredentialUpdate
from mux.drivers.anthropic.resources._authorization import (
    ResourceAuthorization,
    authorize,
    check_record,
    check_ref,
    visible,
    visible_grant,
)
from mux.drivers.anthropic.resources._errors import provider_call, provider_iter
from mux.drivers.anthropic.resources._native import NativeSnapshot, native_snapshot
from mux.drivers.anthropic.resources._secrets import (
    SecretResolver,
    credential_request,
    unavailable_secret,
)
from mux.drivers.anthropic.transport import mutation_client
from mux.errors import UnsupportedCapability


class VaultRecord(Vault):
    created_at: datetime
    native: JsonValue


class CredentialRecord(CredentialInfo):
    native: JsonValue


class Vaults(CoreVaults, Protocol):
    def walk_named(self, scope: Scope, display_name: str) -> AsyncIterator[NativeSnapshot]: ...
    def credential_walk_native(
        self, scope: Scope, vault: ResourceRef
    ) -> AsyncIterator[NativeSnapshot]: ...
    async def create_credential_id(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> str: ...
    def walk(
        self, scope: Scope, *, include_archived: bool = False
    ) -> AsyncIterator[VaultRecord]: ...
    async def retrieve(self, scope: Scope, vault: ResourceRef) -> VaultRecord: ...
    async def create(self, scope: Scope, display_name: str, *, key: str) -> VaultRecord: ...
    async def delete(self, scope: Scope, vault: ResourceRef, *, key: str) -> DeletionReceipt: ...
    def credential_walk(
        self, scope: Scope, vault: ResourceRef, *, require_complete: bool = False
    ) -> AsyncIterator[CredentialRecord]: ...
    async def create_credential(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> CredentialRecord: ...
    async def store_credential(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> None: ...
    async def update_credential(
        self,
        scope: Scope,
        vault: ResourceRef,
        credential_id: str,
        config: CredentialUpdate,
        *,
        key: str,
    ) -> CredentialRecord: ...


def operation(ref: ResourceRef, key: str, action: str) -> Operation:
    now = datetime.now(UTC)
    digest = hashlib.sha256(
        json.dumps({"action": action, "ref": ref.model_dump(mode="json")}, sort_keys=True).encode()
    ).hexdigest()
    return Operation(
        id=key,
        key=key,
        request_digest=digest,
        status="processed",
        resource=ref,
        created_at=now,
        updated_at=now,
    )


def credential_snapshot(model: BaseModel) -> dict[str, JsonValue]:
    """Keep known response fields, excluding unknown echoed credential material."""
    result = cast(
        dict[str, JsonValue],
        model.model_dump(mode="json", include=set(type(model).model_fields), exclude_unset=True),
    )
    for name in tuple(result):
        child: object = getattr(model, name)
        if isinstance(child, BaseModel):
            result[name] = credential_snapshot(child)
    return result


class AnthropicVaults:
    def __init__(
        self,
        client: AsyncAnthropic,
        account_scope_id: str,
        secrets: SecretResolver | None = None,
        authorization: ResourceAuthorization | None = None,
    ) -> None:
        self._client = client
        self._account_scope_id = account_scope_id
        self._secrets = secrets or unavailable_secret
        self._authorization = authorization

    def _vault(self, scope: Scope, item: object, *, display_name: str = "") -> VaultRecord:
        if not isinstance(item, BetaManagedAgentsVault):
            # Existing callers can consume only the id of a create response.
            # Keep its original fields in native; neutral metadata is optional.
            item = BetaManagedAgentsVault.model_construct(**vars(item))
        check_record(scope, item.id, item.metadata)
        return VaultRecord(
            ref=ResourceRef(
                id=item.id,
                kind="vault",
                provider="anthropic",
                account_scope_id=self._account_scope_id,
                tenant_id=scope.tenant_id,
                account_id=scope.account_id,
            ),
            name=getattr(item, "display_name", None) or display_name,
            revision=Revision(local=0),
            created_at=getattr(item, "created_at", None) or datetime(1970, 1, 1, tzinfo=UTC),
            native=cast(
                JsonValue,
                item.model_dump(
                    mode="json", include=set(type(item).model_fields), exclude_unset=True
                ),
            ),
        )

    def _credential(self, item: BetaManagedAgentsCredential) -> CredentialRecord:
        # Response auth schemas contain metadata only; explicitly exclude any
        # unknown response extras, so a secret echoed by a faulty upstream
        # cannot become a stored record or repr.
        native = credential_snapshot(item)
        kind = "environment" if item.auth.type == "environment_variable" else item.auth.type
        return CredentialRecord(
            id=item.id,
            name=item.display_name or item.id,
            kind=kind,
            revision=Revision(local=0),
            native=cast(JsonValue, native),
        )

    async def walk_named(self, scope: Scope, display_name: str) -> AsyncIterator[NativeSnapshot]:
        # The host grants the exact account/agent-derived name, not org enumeration.
        authorize(self._authorization, scope, "vault_name", display_name)
        async for item in provider_iter(self._client.beta.vaults.list(limit=100)):
            if item.display_name == display_name and visible(scope, item.metadata):
                yield native_snapshot(item)

    async def credential_walk_native(
        self, scope: Scope, vault: ResourceRef
    ) -> AsyncIterator[NativeSnapshot]:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        async for item in provider_iter(
            self._client.beta.vaults.credentials.list(vault_id=vault.id)
        ):
            native = credential_snapshot(item)
            # The MCP summary also consumes this legacy top-level SDK extra.
            if item.model_extra is not None and "mcp_server_url" in item.model_extra:
                native["mcp_server_url"] = cast(JsonValue, item.model_extra["mcp_server_url"])
            # The summary consumes only auth type/URL. Unknown upstream auth
            # extras must not carry echoed token material through this snapshot.
            auth = native.get("auth")
            if isinstance(auth, dict):
                native["auth"] = {k: v for k, v in auth.items() if k in {"type", "mcp_server_url"}}
            yield NativeSnapshot(native=native)

    async def create_credential_id(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> str:
        # MCP repo binding consumes only the identity, even on a partial reply.
        return (await self._send_credential(scope, vault, config)).id

    async def walk(
        self, scope: Scope, *, include_archived: bool = False
    ) -> AsyncIterator[VaultRecord]:
        authorize(self._authorization, scope, "vault")
        # Omit the archive filter unless asked, so existing requests keep their bytes.
        vaults = (
            self._client.beta.vaults.list(limit=100, include_archived=True)
            if include_archived
            else self._client.beta.vaults.list(limit=100)
        )
        async for item in provider_iter(vaults):
            if visible(scope, item.metadata) and visible_grant(
                self._authorization, scope, "vault", item.id
            ):
                yield self._vault(scope, item)

    async def retrieve(self, scope: Scope, vault: ResourceRef) -> VaultRecord:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        return self._vault(scope, await provider_call(self._client.beta.vaults.retrieve(vault.id)))

    async def create(self, scope: Scope, display_name: str, *, key: str) -> VaultRecord:
        authorize(self._authorization, scope, "vault")
        return self._vault(
            scope,
            await provider_call(
                mutation_client(self._client).beta.vaults.create(display_name=display_name)
            ),
            display_name=display_name,
        )

    async def ensure(self, scope: Scope, name: str, *, key: str) -> Vault:
        found: list[VaultRecord] = []
        async for vault in self.walk(scope):
            if vault.name == name:
                found.append(vault)
        if found:
            # Host callers retain their own locking and canonical selection;
            # generic ensure chooses the oldest provider-created record.
            return min(found, key=lambda vault: vault.created_at)
        return await self.create(scope, name, key=key)

    async def list(self, scope: Scope, *, page: PageRequest) -> Page[Vault]:
        authorize(self._authorization, scope, "vault")
        kwargs: dict[str, object] = {}
        if page.limit is not None:
            kwargs["limit"] = page.limit
        if page.cursor is not None:
            kwargs["page"] = page.cursor
        if page.order is not None:
            raise UnsupportedCapability(("vault_list_order",), "anthropic.managed_agents")
        result = await provider_call(self._client.beta.vaults.list(**cast(VaultListParams, kwargs)))
        return Page(
            data=tuple(
                self._vault(scope, item)
                for item in (result.data or ())
                if visible(scope, item.metadata)
                and visible_grant(self._authorization, scope, "vault", item.id)
            ),
            next_cursor=result.next_page or None,
            has_more=bool(result.next_page),
        )

    async def credential_walk(
        self, scope: Scope, vault: ResourceRef, *, require_complete: bool = False
    ) -> AsyncIterator[CredentialRecord]:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        paginator = self._client.beta.vaults.credentials.list(vault_id=vault.id)
        if not require_complete:
            async for item in provider_iter(paginator):
                yield self._credential(item)
            return

        seen_cursors: set[str] = set()
        page = await provider_call(paginator)
        while True:
            if "data" not in page.model_fields_set or type(page.data) is not list:
                raise ValueError("invalid credential listing evidence")
            cursor = page.next_page
            if cursor is None:
                if (page.model_extra or {}).get("has_more") is True:
                    raise ValueError("invalid credential listing evidence")
            elif (
                type(cursor) is not str
                or not cursor
                or cursor != cursor.strip()
                or cursor in seen_cursors
            ):
                raise ValueError("invalid credential listing evidence")

            for item in page.data:
                auth = item.auth
                top_level_url = "mcp_server_url" in item.model_fields_set or "mcp_server_url" in (
                    item.model_extra or {}
                )
                if auth.type == "environment_variable":
                    if (
                        top_level_url
                        or "mcp_server_url" in auth.model_fields_set
                        or "mcp_server_url" in (auth.model_extra or {})
                    ):
                        raise ValueError("invalid credential listing evidence")
                elif auth.type in ("static_bearer", "mcp_oauth"):
                    if "secret_name" in auth.model_fields_set or "secret_name" in (
                        auth.model_extra or {}
                    ):
                        raise ValueError("invalid credential listing evidence")
                    if top_level_url:
                        legacy_url: object = getattr(item, "mcp_server_url", None)
                        if type(legacy_url) is not str or legacy_url != getattr(
                            auth, "mcp_server_url", None
                        ):
                            raise ValueError("invalid credential listing evidence")
                yield self._credential(item)

            if cursor is None:
                return
            seen_cursors.add(cursor)
            # The SDK iterator also stops on empty pages, even with a continuation.
            page = await provider_call(page.get_next_page())

    async def credentials(self, scope: Scope, vault: ResourceRef) -> tuple[CredentialInfo, ...]:
        return tuple([item async for item in self.credential_walk(scope, vault)])

    async def create_credential(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> CredentialRecord:
        return self._credential(await self._send_credential(scope, vault, config))

    async def store_credential(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate, *, key: str
    ) -> None:
        # These host paths discarded the SDK create response before M0.
        # Preserve that consumption rather than requiring unused metadata.
        await self._send_credential(scope, vault, config)

    async def _send_credential(
        self, scope: Scope, vault: ResourceRef, config: CredentialCreate
    ) -> BetaManagedAgentsCredential:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        return await credential_request(
            scope,
            config,
            self._secrets,
            lambda kwargs: mutation_client(self._client).beta.vaults.credentials.create(
                vault_id=vault.id, **cast(CredentialCreateParams, kwargs)
            ),
        )

    async def update_credential(
        self,
        scope: Scope,
        vault: ResourceRef,
        credential_id: str,
        config: CredentialUpdate,
        *,
        key: str,
    ) -> CredentialRecord:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        item = await credential_request(
            scope,
            config,
            self._secrets,
            lambda kwargs: self._client.beta.vaults.credentials.update(
                credential_id, **cast(CredentialUpdateParams, {"vault_id": vault.id, **kwargs})
            ),
        )
        return self._credential(item)

    async def put(
        self,
        scope: Scope,
        vault: ResourceRef,
        credential: CredentialBinding,
        *,
        expected: Revision | None,
        key: str,
    ) -> CredentialInfo:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        if (
            expected is not None
            or credential.kind != "static_bearer"
            or credential.mcp_server_url is None
        ):
            raise UnsupportedCapability(
                ("vault_conditional_or_native_credential",), "anthropic.managed_agents"
            )
        config = CredentialCreate.model_validate(
            {
                "display_name": credential.name,
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": credential.mcp_server_url,
                    "token_ref": credential.credential_ref,
                },
            }
        )
        return await self.create_credential(scope, vault, config, key=key)

    async def remove(
        self, scope: Scope, vault: ResourceRef, credential_id: str, *, key: str
    ) -> Operation:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        await provider_call(
            self._client.beta.vaults.credentials.delete(credential_id, vault_id=vault.id)
        )
        return operation(vault, key, "remove_credential")

    async def archive(self, scope: Scope, vault: ResourceRef, *, key: str) -> Operation:
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        await provider_call(self._client.beta.vaults.archive(vault.id))
        return operation(vault, key, "archive_vault")

    async def delete(self, scope: Scope, vault: ResourceRef, *, key: str) -> DeletionReceipt:
        """Delete the vault and its credentials for good, unlike `archive`."""
        authorize(self._authorization, scope, "vault", vault.id)
        check_ref(scope, vault, self._account_scope_id, "vault")
        await provider_call(self._client.beta.vaults.delete(vault.id))
        return DeletionReceipt(operation_id=key, deleted=(vault,))
