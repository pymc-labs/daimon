"""Explicit account authorization and durable host binding injection."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from mux.contracts.ids import ResourceRef, Revision, Scope
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import Environment, ProviderBinding, SessionSpec
from mux.drivers.selfhosted.transport import Transport
from mux.errors import ScopeViolation, UnsupportedCapability

Authorization = Callable[[Scope, str, str | None], bool]
BindingLookup = Callable[[Scope, str], ProviderBinding | None]


@dataclass
class Context:
    transport: Transport
    account_scope_id: str
    agents: Agents
    environments: Environments
    authorization: Authorization
    binding_lookup: BindingLookup | None = None
    bindings: dict[ResourceRef, ProviderBinding] = field(
        default_factory=dict[ResourceRef, ProviderBinding]
    )
    specs: dict[ResourceRef, SessionSpec] = field(default_factory=dict[ResourceRef, SessionSpec])

    def check(self, scope: Scope, ref: ResourceRef, kind: str) -> None:
        if (
            ref.provider != "selfhosted"
            or ref.kind != kind
            or ref.account_scope_id != self.account_scope_id
            or ref.tenant_id != scope.tenant_id
            or (
                ref.account_id != scope.account_id
                and not (kind in ("agent", "environment") and ref.account_id is None)
            )
            or not self.authorization(scope, kind, ref.id)
        ):
            raise ScopeViolation(ref.id, "self-hosted resource is outside authorized scope")

    def ref(self, scope: Scope, kind: str, id_: str) -> ResourceRef:
        return ResourceRef(
            id=id_,
            kind=kind,
            provider="selfhosted",
            account_scope_id=self.account_scope_id,
            tenant_id=scope.tenant_id,
            account_id=scope.account_id if kind == "session" else None,
        )

    def binding(self, scope: Scope, ref: ResourceRef) -> ProviderBinding:
        self.check(scope, ref, "session")
        binding = self.bindings.get(ref)
        if binding is None and self.binding_lookup is not None:
            binding = self.binding_lookup(scope, ref.id)
        if binding is None or (
            binding.provider != "selfhosted"
            or binding.profile != "selfhosted.loop"
            or binding.native_refs.get("session") != ref.id
            or binding.thread.channel.tenant_id != scope.tenant_id
            # An account-less binding is a shared thread's, run as its owner's scope.
            or binding.legacy_account_id not in (None, scope.account_id)
        ):
            raise ScopeViolation(ref.id, "self-hosted session requires its authorized host binding")
        return binding

    @staticmethod
    def revision(binding: ProviderBinding, kind: str) -> Revision:
        encoded = binding.native_refs.get(kind + "_revision_pin")
        return (
            Revision.model_validate_json(encoded)
            if encoded is not None
            else Revision(local=int(binding.native_refs.get(kind + "_revision", "0")))
        )

    def check_environment(self, environment: Environment) -> None:
        spec = environment.spec
        if (
            spec.execution != "self_hosted"
            or spec.sources
            or spec.packages
            or (
                spec.network is not None
                and (spec.network.mode != "unrestricted" or spec.network.allowed_hosts)
            )
        ):
            raise self.missing_capability_error("environment_execution_policy")

    def missing_capability_error(self, name: str) -> UnsupportedCapability:
        return UnsupportedCapability((name,), "selfhosted.loop")
