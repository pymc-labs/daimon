"""The sweep deletes each provider session under the key it was created with."""

import uuid
from collections.abc import Mapping

import pytest
from daimon.core import provider_purge
from daimon.core.stores.mux_erasure import ProviderSession
from daimon.core.turn import openai_deployment


class _Upstream:
    """Answers the session delete: one idle read, then the DELETE."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def request(
        self,
        method: str,
        path: str,
        *,
        body: object = None,
        query: Mapping[str, str | int] | None = None,
        key: str | None = None,
    ) -> dict[str, object]:
        self.calls.append((method, path))
        if path.startswith("/files/") and method == "GET":
            return {"id": "f-1", "filename": ".env", "bytes": 9, "created_at": 0}
        return {"id": "s-1", "status": "idle", "vault_ids": []} if method == "GET" else {}


async def test_each_session_is_deleted_with_its_own_key_and_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = uuid.uuid4()
    own = _Upstream()
    asked: list[tuple[str, str, str, str | None]] = []

    def resolve(
        tenant_id: str, profile: str, account_scope_id: str, *, openai_project: str | None
    ) -> _Upstream | None:
        asked.append((tenant_id, profile, account_scope_id, openai_project))
        return own if account_scope_id == "proj-own" else None

    monkeypatch.setattr(openai_deployment, "usage_transport", resolve)
    sessions = [
        ProviderSession(
            tenant,
            "openai",
            "s-1",
            "proj-own",
            "openai.persistent_workspace",
            {"env_file": "file:f-1"},
        ),
        ProviderSession(tenant, "openai", "s-2", "default", "openai.conversation_only"),
        ProviderSession(tenant, "gemini", "s-3", "g", "gemini.interactions"),
    ]

    saved = provider_purge.savable(sessions)
    assert [item.session_id for item in saved] == ["s-1", "s-2"], "only OpenAI's can be deleted"
    done = [
        await provider_purge.delete_provider_session(
            item, account_id=uuid.uuid4(), openai_project="proj-new"
        )
        for item in saved
    ]
    assert done == [True, False], "a session whose key is not set waits"
    assert asked == [
        (str(tenant), "openai.persistent_workspace", "proj-own", "proj-new"),
        (str(tenant), "openai.conversation_only", "default", "proj-new"),
    ], (
        "each OpenAI session resolves its own operator row, never the bare default key; "
        "the deployment's named project goes with it"
    )
    assert own.calls == [
        ("GET", "/agents/sessions/s-1"),
        ("DELETE", "/agents/sessions/s-1"),
        ("GET", "/files/f-1"),
        ("DELETE", "/files/f-1"),
    ], "deleted with its keys file on the transport its own key resolved, under the tenant's scope"
