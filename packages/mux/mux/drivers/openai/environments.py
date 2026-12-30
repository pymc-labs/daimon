"""Environment port maps reusable hosted templates; eval environments are self-hosted.

A self-hosted environment has no template: each session gets its own from the provider
(`codex exec-server` connects to it), so the port returns one fixed reference for it.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final

from mux.contracts.ids import Page, PageRequest, ResourceRef, Revision, Scope
from mux.contracts.receipts import DeletionReceipt, Operation
from mux.contracts.resources import (
    Environment,
    EnvironmentFilter,
    EnvironmentPatch,
    EnvironmentSpec,
    WorkspaceSource,
    self_hosted_allowed,
)
from mux.drivers.openai._common import (
    Context,
    objects,
    owned,
    page_of,
    query,
    revision,
    text,
    timestamp,
)
from mux.drivers.openai.mounts import path, workspace_sources
from mux.drivers.openai.transport import Object, object_json, segment
from mux.profiles import PACKAGE_MANAGERS
from mux.profiles.openai import MAX_ALLOWED_HOSTS

#: The environment reference sessions use to ask for a self-hosted environment.
SELF_HOSTED: Final = "self_hosted"
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


class OpenAIEnvironments:
    def __init__(self, context: Context) -> None:
        self._c = context

    def _decode(self, scope: Scope, raw: Object) -> Environment:
        network = object_json(raw.get("network") or {})
        native_mode = network.get("access")
        mode = {"enabled": "unrestricted", "disabled": "none", "restricted": "limited"}.get(
            text(native_mode) if native_mode is not None else ""
        )
        sources: list[WorkspaceSource] | None = None
        if "files" in raw:
            sources = []
            for file in objects(raw["files"]):
                if file.get("type") != "file_id":
                    raise self._c.missing_capability_error("confidential_environment_sources")
                sources.append(
                    WorkspaceSource(
                        kind="file",
                        target_path=path(text(file["path"])),
                        artifact=self._c.ref(scope, "artifact", "file:" + text(file["file_id"])),
                    )
                )
        spec = EnvironmentSpec.model_validate(
            {
                "name": raw.get("name") or "",
                "network": {"mode": mode, "allowed_hosts": network.get("allowed_domains", [])}
                if mode is not None
                else None,
                "packages": raw.get("packages"),
                "sources": sources,
            }
        )
        return Environment(
            ref=self._c.ref(scope, "environment", text(raw["id"])),
            revision=revision(raw),
            spec=spec,
            created_at=timestamp(raw["created_at"]),
        )

    @owned
    async def create(self, scope: Scope, spec: EnvironmentSpec, *, key: str) -> Environment:
        self._c.authorize(scope, "environment")
        if spec.execution == "self_hosted":
            return self._self_hosted(scope, spec)
        if (
            spec.execution != "hosted"
            or spec.description is not None
            or spec.scope is not None
            or spec.metadata
            or spec.native_config is not None
        ):
            raise self._c.missing_capability_error("environment_configuration")
        body: Object = {"name": spec.name}
        if spec.sources is not None:
            body["files"] = [value for value in workspace_sources(scope, spec.sources, self._c)]
        if spec.packages is not None:
            if set(spec.packages) - set(PACKAGE_MANAGERS):
                raise self._c.missing_capability_error("environment_packages")
            body["packages"] = {k: list(v) for k, v in spec.packages.items()}
        if spec.network is not None:
            hosts = len(spec.network.allowed_hosts)
            if spec.network.mode == "limited" and not 1 <= hosts <= MAX_ALLOWED_HOSTS:
                raise self._c.missing_capability_error("environment_network")
            body["network"] = {
                "access": {"none": "disabled", "limited": "restricted", "unrestricted": "enabled"}[
                    spec.network.mode
                ],
                "allowed_domains": list(spec.network.allowed_hosts),
            }
        return self._decode(
            scope, await self._c.call("POST", "/agents/environments/templates", body=body)
        )

    def _self_hosted(self, scope: Scope, spec: EnvironmentSpec) -> Environment:
        bare = EnvironmentSpec(name=spec.name, execution="self_hosted", purpose=spec.purpose)
        if not self_hosted_allowed(spec) or spec != bare:
            raise self._c.missing_capability_error("self_hosted_environment")
        ref = self._c.ref(scope, "environment", SELF_HOSTED)
        return Environment(ref=ref, revision=Revision(local=1), spec=spec, created_at=_EPOCH)

    @owned
    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Environment:
        self._c.check(scope, ref, "environment")
        if ref.id == SELF_HOSTED:
            return self._self_hosted(
                scope, EnvironmentSpec(name=SELF_HOSTED, execution="self_hosted", purpose="eval")
            )
        raw = await self._c.call("GET", "/agents/environments/templates/" + segment(ref.id))
        if raw.get("id") != ref.id:
            raise ValueError("wrong environment identity")
        return self._decode(scope, raw)

    @owned
    async def list(
        self, scope: Scope, *, filters: EnvironmentFilter, page: PageRequest
    ) -> Page[Environment]:
        self._c.authorize(scope, "environment")
        if not scope.is_platform:
            raise self._c.missing_capability_error("tenant_environment_listing")
        if filters.name is not None or filters.include_archived:
            raise self._c.missing_capability_error("environment_filters")
        return page_of(
            await self._c.call("GET", "/agents/environments/templates", params=query(page)),
            lambda item: self._decode(scope, item),
        )

    @owned
    async def update(
        self,
        scope: Scope,
        ref: ResourceRef,
        patch: EnvironmentPatch,
        *,
        expected: Revision,
        key: str,
    ) -> Environment:
        self._c.check(scope, ref, "environment")
        raise self._c.missing_capability_error("environment_conditional_update")

    @owned
    async def archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> Operation:
        self._c.check(scope, ref, "environment")
        raise self._c.missing_capability_error("environment_archive")

    @owned
    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        self._c.check(scope, ref, "environment")
        await self._c.call("DELETE", "/agents/environments/templates/" + segment(ref.id))
        return DeletionReceipt(operation_id=key, deleted=(ref,))
