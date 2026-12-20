"""The pool secret and the per-conversation tokens derived from it.

A token is scoped to one container instance: the key names the conversation and the nonce changes
at every start, so a token outlives neither. Both are re-derivable after a manager restart.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
from pathlib import Path
from typing import Literal

SECRET_BYTES = 32
#: `harness` is a container's `HARNESS_TOKEN`; `pool` is its token for the manager's pass-through.
Purpose = Literal["pool", "harness"]


def load_secret(path: Path) -> bytes:
    """Read the pool secret, creating it (mode 0600) on first use."""
    try:
        secret = path.read_bytes()
    except FileNotFoundError:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        secret = secrets.token_bytes(SECRET_BYTES)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as file:
            file.write(secret)
            os.fsync(file.fileno())
    if len(secret) != SECRET_BYTES:
        raise RuntimeError(f"the pool secret at {path} must be {SECRET_BYTES} bytes")
    return secret


def derive(secret: bytes, purpose: Purpose, key: str, nonce: str) -> str:
    return hmac.new(secret, f"{purpose}:{key}:{nonce}".encode(), hashlib.sha256).hexdigest()
