"""Prevent migration and lifecycle tests from using different approval record shapes."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

_CREATED = datetime(2026, 1, 15, tzinfo=UTC)


def proof_evidence(
    principal_id: UUID, *, provider_session: str = "provider-original"
) -> dict[str, dict[str, object]]:
    return {
        "source": {
            "guild_id": "workspace",
            "parent_channel_id": "room",
            "thread_id": "thread",
            "message_id": "message",
            "provider_session_id": provider_session,
            "principal_id": str(principal_id),
        },
        "execution": {
            "origin_id": str(uuid4()),
            "mapping_id": str(uuid4()),
            "token_id": str(uuid4()),
            "recovery_deadline": "2026-01-15T00:05:00Z",
            "attempt_digest": "A" * 43,
        },
        "attachment": {
            "upstream_url": "https://receiver.example/tools",
            "relay_url": "https://service.example/mcp-identity/sample",
            "registration_digest": "A" * 43,
        },
        "authority": {"destination_key": "indistinguishable", "authority_digest": "A" * 43},
        "declaration": {"kind": "write", "cannot_undo": False},
    }


def proof_values(
    tenant_id: UUID, account_id: UUID, principal_id: UUID, *, platform_user_id: str = "requester"
) -> dict[str, object]:
    return {
        "id": uuid4(),
        "tenant_id": tenant_id,
        "account_id": account_id,
        "platform_user_id": platform_user_id,
        "agent_id": uuid4(),
        "run_id": uuid4(),
        "decision_id": '["managed_agents","provider-original","tool-use"]',
        "server": "sample",
        "tool": "change",
        "arguments": '{"name":"example"}',
        "evidence": proof_evidence(principal_id),
        "card": {"message_ids": [], "posted": False},
        "status": "pending",
        "created_at": _CREATED,
        "expires_at": _CREATED + timedelta(minutes=2),
        "answered_at": None,
        "claimed_at": None,
        "finished_at": None,
        "unconfirmed_at": None,
        "receipt": None,
        "allowed_by": None,
    }
