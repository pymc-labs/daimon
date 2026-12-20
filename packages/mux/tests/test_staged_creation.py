"""Returned fields reach the staged caller without projection or another request."""

import httpx
import pytest
from mux.contracts.actions import UserMessage
from mux.contracts.ids import ResourceRef, Revision, Scope
from mux.contracts.resources import SessionSpec
from mux.drivers.anthropic import (
    AnthropicManagedAgents,
    SessionCreate,
    SessionReceipt,
    StagedSession,
)
from mux.drivers.anthropic.resources._authorization import ResourceAuthorization
from mux.errors import ScopeViolation, UnsupportedCapability
from mux.testing.drivers.anthropic.ma_models import ma_session
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

SCOPE = Scope(
    tenant_id="tenant", account_id="account", principal_id="host", authorization_id="auth"
)
NAMESPACE = "anthropic.session_create"
AUTH = ResourceAuthorization(SCOPE, frozenset({("agent", "ag_1"), ("environment", "env_1")}))


def spec():
    def ref(kind, identifier):
        return ResourceRef(
            id=identifier,
            kind=kind,
            provider="anthropic",
            account_scope_id="org",
            tenant_id=SCOPE.tenant_id,
            account_id=SCOPE.account_id,
        )

    return SessionSpec(
        agent=ref("agent", "ag_1"),
        environment=ref("environment", "env_1"),
        agent_revision=Revision(local=0),
        config_revision=0,
        metadata={
            "daimon_tenant": "tenant",
            "daimon_account": "account",
            "daimon_chat_session_id": "grant",
        },
    )


@pytest.mark.parametrize(
    ("response_metadata", "expected_tenant", "rejects"),
    [(None, None, False), ({"daimon_tenant": "foreign"}, "foreign", True)],
)
async def test_receipt_uses_only_response_fields(response_metadata, expected_tenant, rejects):
    expected = ma_session(id="sess_1").model_dump(mode="json")
    expected.pop("metadata", None)
    if response_metadata is not None:
        expected["metadata"] = response_metadata
    expected["future_field"] = {"kept": True}
    transport = ScriptedTransport()
    transport.queue(ScriptedReply("POST", "/v1/sessions", httpx.Response(200, json=expected)))
    async with transport.client() as client:
        backend = AnthropicManagedAgents(client, account_scope_id="org", authorization=AUTH)
        port = backend.extension(SessionCreate, namespace=NAMESPACE, version=1)
        staged = await port.begin_create(SCOPE, spec(), key="stage")
        assert staged.receipt == SessionReceipt("sess_1", expected_tenant, None, None)
        if rejects:
            with pytest.raises(ScopeViolation, match="provider record belongs to another tenant"):
                staged.project()
        else:
            assert staged.project().native["future_field"] == {"kept": True}
    transport.assert_consumed()
    assert len(transport.requests) == 1
    assert "resources" not in transport.requests[0].json()


class OrdinaryPort:
    async def create(self, *args, **kwargs):
        pytest.fail("ordinary creation must not run through the staged extension")


class StagedPort(OrdinaryPort):
    async def begin_create(self, scope, request, *, key, initial=None):
        assert scope is SCOPE
        assert request == spec()
        assert key == "injected"
        assert initial is None
        return StagedSession(lambda: SessionReceipt("injected", None, None, None), self.project)

    def project(self):
        pytest.fail("reading the injected receipt must not project")


class FalseyStagedPort(StagedPort):
    def __bool__(self):
        return False


class FalseyOrdinaryPort(OrdinaryPort):
    def __bool__(self):
        return False


@pytest.mark.parametrize(
    "port_type", [OrdinaryPort, FalseyOrdinaryPort, StagedPort, FalseyStagedPort]
)
async def test_staged_extension_obeys_injection_even_if_falsey(port_type):
    supplied = port_type()
    transport = ScriptedTransport()
    async with transport.client() as client:
        backend = AnthropicManagedAgents(
            client, account_scope_id="org", authorization=AUTH, sessions=supplied
        )
        if isinstance(supplied, StagedPort):
            selected = backend.extension(SessionCreate, namespace=NAMESPACE, version=1)
            assert selected is supplied
            result = await selected.begin_create(SCOPE, spec(), key="injected")
            assert result.receipt.session_id == "injected"
        else:
            with pytest.raises(UnsupportedCapability, match=NAMESPACE):
                backend.extension(SessionCreate, namespace=NAMESPACE, version=1)
    assert not transport.requests


async def test_staged_refuses_initial_before_post():
    transport = ScriptedTransport()
    async with transport.client() as client:
        backend = AnthropicManagedAgents(client, account_scope_id="org", authorization=AUTH)
        selected = backend.extension(SessionCreate, namespace=NAMESPACE, version=1)
        with pytest.raises(UnsupportedCapability, match="session_create_initial_message"):
            await selected.begin_create(SCOPE, spec(), key="stage", initial=UserMessage(content=()))
    assert not transport.requests


async def test_creation_namespace_is_driver_owned():
    from mux.drivers.anthropic import SESSION_CREATE_NAMESPACE
    from mux.drivers.anthropic.sessions_lifecycle import (
        SESSION_CREATE_NAMESPACE as driver_namespace,
    )

    assert SESSION_CREATE_NAMESPACE is driver_namespace
    assert SESSION_CREATE_NAMESPACE == NAMESPACE
    supplied = StagedPort()
    async with ScriptedTransport().client() as client:
        backend = AnthropicManagedAgents(
            client, account_scope_id="org", authorization=AUTH, sessions=supplied
        )
        assert (
            backend.extension(SessionCreate, namespace=SESSION_CREATE_NAMESPACE, version=1)
            is supplied
        )
