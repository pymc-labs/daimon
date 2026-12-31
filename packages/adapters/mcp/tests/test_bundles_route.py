"""Tests for PUT /bundles — auth, streamed cap, gzip check, rate limit, happy path."""

from __future__ import annotations

import gzip
import hashlib
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import FileMetadata
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core import bundle_handle
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpSettings,
    Settings,
)
from daimon.core.mcp_auth import mint_agent_mcp_token
from daimon.core.stores import agent_backends
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.pending_file_deletes import list_due_pending_file_deletes
from daimon.testing.factories import make_account
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette

from .harness import exact_answer, marked_twin

_TENANT_ID: uuid.UUID = uuid.uuid4()
_AGENT_ID: uuid.UUID = uuid.uuid4()
_VALID_TOKEN = "bearer-test-token"
_SECRET = "a" * 32


class _FilesUploadCapture:
    """Records POST /v1/files calls and serves a real FileMetadata.

    Transport-level fake per guideline:testing T3 — no method-level mock on
    the SDK's upload call. Counts calls so cap/gzip tests can assert zero
    uploads happened.
    """

    def __init__(self, *, file_id: str = "file_bundle_test") -> None:
        self.file_id = file_id
        self.upload_count = 0
        self.uploaded_bodies: list[bytes] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/files" and request.method == "POST":
            self.upload_count += 1
            self.uploaded_bodies.append(request.content)
            metadata = FileMetadata(
                id=self.file_id,
                created_at=datetime.now(UTC),
                filename="bundle.tar.gz",
                mime_type="application/gzip",
                size_bytes=len(request.content),
                type="file",
            )
            return httpx.Response(200, json=metadata.model_dump(mode="json"))
        raise AssertionError(f"unexpected request: {request.method} {request.url.path}")


def _client_for(capture: _FilesUploadCapture) -> AsyncAnthropic:
    transport = httpx.MockTransport(capture.handler)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    return AsyncAnthropic(api_key="test", http_client=http_client)


def _build_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    anthropic: AsyncAnthropic,
    tokens: dict[str, dict[str, object]] | None = None,
    bundle_max_bytes: int = 25 * 1024 * 1024,
    bundle_uploads_per_hour: int = 20,
    signed: bool = False,
) -> Starlette:
    """`signed` checks real tokens; without it only `tokens` are known."""
    effective_tokens: dict[str, dict[str, object]] = tokens or {
        _VALID_TOKEN: {
            "client_id": "test",
            "tenant_id": str(_TENANT_ID),
            "agent_id": str(_AGENT_ID),
            "jti": "jti-fixed",
        }
    }
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=SecretStr(_SECRET),
                public_url=HttpUrl("https://x/mcp"),
                bundle_max_bytes=bundle_max_bytes,
                bundle_uploads_per_hour=bundle_uploads_per_hour,
            ),
        ),
        sessionmaker=sessionmaker,
        auth=None if signed else StaticTokenVerifier(tokens=effective_tokens),
        anthropic=anthropic,
    )


async def _chunked_body(total_bytes: int, chunk_size: int = 1024) -> AsyncIterator[bytes]:
    """An async generator content= source — httpx omits Content-Length for it."""
    sent = 0
    chunk = b"\x1f\x8bx" * (chunk_size // 3 + 1)
    while sent < total_bytes:
        piece = chunk[: min(chunk_size, total_bytes - sent)]
        sent += len(piece)
        yield piece


# ---------------------------------------------------------------------------
# auth
# ---------------------------------------------------------------------------


async def test_bundles_no_authorization_header_returns_401(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put("/bundles", content=gzip.compress(b"data"))
    assert r.status_code == 401, "missing Authorization header must be rejected with 401"
    assert capture.upload_count == 0, "no upload should be attempted without auth"


async def test_bundles_rejected_bearer_returns_401(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=gzip.compress(b"data"),
            headers={"Authorization": "Bearer forged-invalid-token"},
        )
    assert r.status_code == 401, "a token the verifier rejects must return 401"
    assert capture.upload_count == 0, "no upload should be attempted with a rejected token"


async def test_a_content_free_credential_cannot_upload_a_bundle(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The mail-deciding step's mark makes a valid token as good as a forged one here."""
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture), signed=True)
    async with sessionmaker.begin() as db:
        account = await make_account(db)
        token = await mint_agent_mcp_token(
            db,
            account_id=account.id,
            tenant_id=account.tenant_id,
            agent_id=_AGENT_ID,
            label="report",
            secret=_SECRET.encode(),
            now=datetime.now(UTC),
            ttl_days=1,
            purpose="report",
        )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:

        async def upload(bearer: str) -> httpx.Response:
            return await client.put(
                "/bundles",
                content=gzip.compress(b"data"),
                headers={"Authorization": f"Bearer {bearer}"},
            )

        marked = await upload(marked_twin(token, _SECRET.encode()))
        invalid = await upload("not-a-token")
        assert capture.upload_count == 0, "no refused request uploads"
        unmarked = await upload(token)
    assert exact_answer(marked) == exact_answer(invalid) == (401, [(b"content-length", b"0")], b"")
    assert (unmarked.status_code, capture.upload_count) == (200, 1)


async def test_bundles_missing_tenant_id_claim_returns_403(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token = "token-no-tenant"
    capture = _FilesUploadCapture()
    app = _build_app(
        sessionmaker,
        anthropic=_client_for(capture),
        tokens={token: {"client_id": "test", "agent_id": str(_AGENT_ID)}},
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=gzip.compress(b"data"),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert r.status_code == 403, "a verified token with no tenant_id claim must be rejected"
    assert capture.upload_count == 0


async def test_bundles_missing_agent_id_claim_returns_403(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A plain account token (tenant scope, no agent scope) cannot upload — T-21-04-B."""
    token = "token-no-agent"
    capture = _FilesUploadCapture()
    app = _build_app(
        sessionmaker,
        anthropic=_client_for(capture),
        tokens={token: {"client_id": "test", "tenant_id": str(_TENANT_ID)}},
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=gzip.compress(b"data"),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert r.status_code == 403, (
        "a verified token with a tenant_id but no agent_id claim must be rejected"
    )
    assert capture.upload_count == 0, "no upload should be attempted without agent scope"


# ---------------------------------------------------------------------------
# size cap
# ---------------------------------------------------------------------------


async def test_bundles_content_length_over_cap_returns_413(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture), bundle_max_bytes=100)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=b"\x1f\x8b" + b"x" * 200,
            headers={"Authorization": f"Bearer {_VALID_TOKEN}"},
        )
    assert r.status_code == 413, "a declared length over the cap must be refused"
    assert capture.upload_count == 0, "an oversize declared length must never reach the SDK"


async def test_bundles_chunked_body_exceeds_cap_mid_stream_returns_413(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """No Content-Length header (chunked) — only the mid-stream running-total
    check can catch this; the header-only precedent would let it through."""
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture), bundle_max_bytes=100)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=_chunked_body(total_bytes=500),
            headers={"Authorization": f"Bearer {_VALID_TOKEN}"},
        )
    assert r.status_code == 413, "a chunked body exceeding the cap mid-stream must be refused"
    assert capture.upload_count == 0, "an oversize streamed body must never reach the SDK"


# ---------------------------------------------------------------------------
# gzip check
# ---------------------------------------------------------------------------


async def test_bundles_non_gzip_body_returns_415(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles",
            content=b"not gzip at all",
            headers={"Authorization": f"Bearer {_VALID_TOKEN}"},
        )
    assert r.status_code == 415, "a non-gzip body must be refused with 415"
    assert capture.upload_count == 0, "a non-gzip body must never reach the SDK"


# ---------------------------------------------------------------------------
# rate limit
# ---------------------------------------------------------------------------


async def test_bundles_second_upload_within_hour_returns_429(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app = _build_app(sessionmaker, anthropic=_client_for(capture), bundle_uploads_per_hour=1)
    transport = httpx.ASGITransport(app=app)
    body = gzip.compress(b"first upload payload")
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        first = await ac.put(
            "/bundles", content=body, headers={"Authorization": f"Bearer {_VALID_TOKEN}"}
        )
        second = await ac.put(
            "/bundles", content=body, headers={"Authorization": f"Bearer {_VALID_TOKEN}"}
        )
    assert first.status_code == 200, f"first upload under the limit should succeed: {first.text}"
    assert second.status_code == 429, "second upload beyond the per-hour cap must be refused"
    assert capture.upload_count == 1, "the rate-limited call must never reach the SDK"


# ---------------------------------------------------------------------------
# happy path
# ---------------------------------------------------------------------------


async def test_bundles_happy_path_returns_signed_handle_and_enqueues_delete(
    sessionmaker: async_sessionmaker[AsyncSession],
    db_session: AsyncSession,
) -> None:
    capture = _FilesUploadCapture(file_id="file_happy_path")
    app = _build_app(sessionmaker, anthropic=_client_for(capture))
    transport = httpx.ASGITransport(app=app)
    body = gzip.compress(b"a small real gzip bundle body")

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.put(
            "/bundles", content=body, headers={"Authorization": f"Bearer {_VALID_TOKEN}"}
        )

    assert r.status_code == 200, f"expected 200, got {r.status_code}: {r.text}"
    payload = r.json()
    assert set(payload) == {"bundle", "sha256", "size_bytes", "expires_at"}, (
        "response must carry exactly bundle, sha256, size_bytes, expires_at"
    )
    assert payload["sha256"] == hashlib.sha256(body).hexdigest(), (
        "sha256 must be over the exact uploaded bytes"
    )
    assert payload["size_bytes"] == len(body), "size_bytes must equal the uploaded body length"

    claims = bundle_handle.verify(
        _SECRET,
        payload["bundle"],
        tenant_id=_TENANT_ID,
        agent_id=_AGENT_ID,
        now=datetime.now(UTC),
    )
    assert claims is not None, "the returned handle must verify against the caller's own claims"
    assert claims.file_id == "file_happy_path", (
        "the handle's file_id must be the id the fake Files API returned"
    )

    due = await list_due_pending_file_deletes(
        db_session, now=datetime.now(UTC) + timedelta(days=365)
    )
    matching = [row for row in due if row.file_id == "file_happy_path"]
    assert len(matching) == 1, "exactly one pending-delete row must exist for the uploaded file_id"


async def _hosted_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    capture: _FilesUploadCapture,
    token: dict[str, object],
) -> tuple[Starlette, uuid.UUID, uuid.UUID]:
    """An app whose token names an agent that runs on a self-hosted harness."""
    async with sessionmaker.begin() as db:
        tenant_id = (await make_account(db)).tenant_id
        agent_id = uuid.uuid4()
        await agent_backends.put_revision(
            db,
            tenant_id=tenant_id,
            agent_id=agent_id,
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="d",
        )
    claims = {"client_id": "test", "tenant_id": str(tenant_id), "agent_id": str(agent_id), **token}
    app = _build_app(sessionmaker, anthropic=_client_for(capture), tokens={_VALID_TOKEN: claims})
    return app, tenant_id, agent_id


async def test_a_bundle_for_an_agent_on_another_provider_is_kept_by_daimon(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    capture = _FilesUploadCapture()
    app, tenant_id, agent_id = await _hosted_app(sessionmaker, capture, {})
    body = gzip.compress(b"a small real gzip bundle body")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as ac:
        r = await ac.put(
            "/bundles", content=body, headers={"Authorization": f"Bearer {_VALID_TOKEN}"}
        )
    assert r.status_code == 200, f"expected 200, got {r.status_code}: {r.text}"
    assert capture.upload_count == 0, "no Files API object is made for it"
    claims = bundle_handle.verify(
        _SECRET, r.json()["bundle"], tenant_id=tenant_id, agent_id=agent_id, now=datetime.now(UTC)
    )
    held_id = claims and bundle_handle.held_bundle_id(claims.file_id)
    assert held_id is not None, "the handle names the row Daimon keeps"
    async with sessionmaker() as db:
        kept = await conversations.get_bundle(
            db,
            tenant_id=tenant_id,
            agent_id=str(agent_id),
            bundle_id=held_id,
            now=datetime.now(UTC),
        )
    assert kept is not None and kept.content == body, "the row holds the uploaded bytes"
    assert kept.sha256 == hashlib.sha256(body).hexdigest(), "and their hash"


async def test_a_bundle_too_big_to_ride_in_a_message_is_refused_at_upload(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("daimon.adapters.mcp.bundles.MAX_FILE_BYTES", 100)
    app, _, _ = await _hosted_app(sessionmaker, _FilesUploadCapture(), {})
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as ac:
        r = await ac.put(
            "/bundles",
            content=_chunked_body(500),
            headers={"Authorization": f"Bearer {_VALID_TOKEN}"},
        )
    assert r.status_code == 413, "a file a conversation would drop is refused when sent"
    assert "100 byte limit" in r.text, "and says the limit that applies"
