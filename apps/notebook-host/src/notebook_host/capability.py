"""Capability-token verification for notebook-host uploads.

Mirror of ``daimon.core.notebooks.capability`` (the mint side). Duplicated, not
imported: the notebook-host is a standalone app and does not depend on
daimon-core. The two are kept in lockstep by tests on each side. The signature
is verified against the full ``admin_secrets`` rotation list, constant-time and
with no short-circuit — same property as ``admin.py:_bearer_dep``.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
from datetime import UTC, datetime
from typing import Literal

from fastapi import HTTPException, status
from pydantic import BaseModel, ValidationError

Op = Literal["blog", "notebook", "notebook_edit", "data"]


class CapabilityClaims(BaseModel):
    slug: str
    op: Op
    name: str | None
    max_bytes: int
    exp: int
    jti: str
    # The bot's tenant id. A host without per-notebook origins serves only
    # listed tenants (``admin._admit_tenant``); tokens without one predate this.
    tenant: str | None = None
    # How long a read-only scratch notebook is kept, as asked by the agent.
    # Clamped to ``max_notebook_ttl_seconds``. None (tokens from an older bot)
    # falls back to ``subprocess_ttl_seconds``.
    notebook_ttl_seconds: int | None = None
    # A data file's publication: the generation (upload link ``jti``) of the
    # notebook it belongs to. The host refuses the file once that generation
    # was taken back. None for a link made before links were bound; it is
    # refused once any generation of the name was taken back.
    gen: str | None = None


def _unb64(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def verify_token(secrets: list[str], token: str, *, now: datetime) -> CapabilityClaims:
    """Verify the HMAC signature (any rotation secret) and expiry. 403 on failure.

    Public-endpoint hardening: any malformed token (bad split, non-base64 part,
    or a payload that isn't valid claims JSON) maps to 403, never an unhandled 500.
    """
    try:
        payload_b64, sig_b64 = token.split(".", 1)
        provided_sig = _unb64(sig_b64)
    except (ValueError, binascii.Error) as exc:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "malformed token") from exc
    # Constant-time, no short-circuit — no timing leak of which rotation secret matched.
    matched = False
    for secret in secrets:
        expected = hmac.new(secret.encode(), payload_b64.encode(), hashlib.sha256).digest()
        if hmac.compare_digest(provided_sig, expected):
            matched = True
    if not matched:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "bad signature")
    try:
        claims = CapabilityClaims.model_validate_json(_unb64(payload_b64))
    except (ValueError, binascii.Error, ValidationError) as exc:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "malformed token") from exc
    if datetime.fromtimestamp(claims.exp, tz=UTC) < now:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "token expired")
    return claims
