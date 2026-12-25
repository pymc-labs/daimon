"""The error taxonomy.

`MuxError` is the root. A driver catches every provider SDK exception at its
boundary and raises one of these instead, so no SDK type ever reaches the
host. A message that might be ambiguous on delivery is not an exception: it
comes back as a receipt whose status is `outcome_unknown`.
"""

from __future__ import annotations

import math
import re
import ssl
from collections.abc import Collection
from typing import Literal

ProviderErrorCategory = Literal[
    "auth",
    "permission",
    "not_found",
    "conflict",
    "invalid_request",
    "rate_limited",
    "overloaded",
    "upstream",
    "transient_network",
]

PROVIDER_ERROR_CATEGORIES: tuple[ProviderErrorCategory, ...] = (
    "auth",
    "permission",
    "not_found",
    "conflict",
    "invalid_request",
    "rate_limited",
    "overloaded",
    "upstream",
    "transient_network",
)


class MuxError(Exception):
    """Base for everything mux raises."""


class InvalidConfig(MuxError):
    """A channel's backend configuration cannot be resolved.

    For example a non-default backend without a model, or a profile that
    belongs to another provider.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class UnsupportedCapability(MuxError):
    """Admission refused: the profile cannot meet what the config requires.

    `missing` lists every required capability the profile does not support,
    not just the first, so the host can show the whole gap at once.
    """

    def __init__(self, missing: tuple[str, ...], profile: str) -> None:
        super().__init__(f"profile {profile!r} does not support {', '.join(missing)}")
        self.missing = missing
        self.profile = profile


class ExtensionVersionError(MuxError):
    """The profile offers the extension namespace, but not this version."""

    def __init__(self, namespace: str, requested: int, offered: tuple[int, ...]) -> None:
        super().__init__(
            f"extension {namespace!r} v{requested} is not offered (offered: {offered})"
        )
        self.namespace = namespace
        self.requested = requested
        self.offered = offered


class ScopeViolation(MuxError):
    """A reference belongs to another tenant, or to no binding the scope may use."""

    def __init__(self, resource_id: str, reason: str) -> None:
        super().__init__(f"{resource_id}: {reason}")
        self.resource_id = resource_id
        self.reason = reason


class ContinuityLost(MuxError):
    """The thread's conversation or workspace is gone and cannot be continued.

    Raised instead of starting fresh: a silent fresh start is a bug.
    `binding_id` is the `ProviderBinding.id` of the thread.
    """

    def __init__(self, binding_id: str, evidence: tuple[str, ...]) -> None:
        super().__init__(f"continuity lost for binding {binding_id}: {'; '.join(evidence)}")
        self.binding_id = binding_id
        self.evidence = evidence


class HistoryNotFound(ContinuityLost):
    """The provider no longer has the conversation it was asked to continue.

    Its key now belongs to another project, or the provider deleted it. The host's
    own transcript of the thread is untouched, so a host may start a fresh session
    from it instead of ending the thread.
    """


class BindingConflict(MuxError):
    """A compare-and-swap on a thread binding lost to another writer."""

    def __init__(self, expected_generation: int, actual_generation: int) -> None:
        super().__init__(
            f"binding generation is {actual_generation}, expected {expected_generation}"
        )
        self.expected_generation = expected_generation
        self.actual_generation = actual_generation


class OperationConflict(MuxError):
    """An operation key was reused with a different request."""

    def __init__(self, key: str) -> None:
        super().__init__(f"operation key {key!r} was already used for a different request")
        self.key = key


class MigrationUnsupported(MuxError):
    """Moving an existing thread to another backend is not supported yet."""

    def __init__(self, thread_id: str) -> None:
        super().__init__(f"thread {thread_id} cannot move to another backend")
        self.thread_id = thread_id


#: A server's certificate that could not be verified: nothing was sent, no retry helps.
CERTIFICATE_UNVERIFIED = "certificate_unverified"


def certificate_unverified(error: BaseException | None) -> bool:
    """Whether `error`, or anything it came from, is a certificate that did not verify."""
    pending, seen = [error], set[int]()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ssl.SSLCertVerificationError) or (
            isinstance(current, ProviderError) and current.native_code == CERTIFICATE_UNVERIFIED
        ):
            return True
        pending += (current.__cause__, current.__context__)
    return False


DEFAULT_RETRY_AFTER_S = 30.0
MAX_RETRY_AFTER_S = 600.0


def bounded_retry_after(seconds: float | None) -> float:
    """A 429's wait: the provider's own hint, else 30 s, never more than 10 minutes."""
    if seconds is None or not math.isfinite(seconds):
        return DEFAULT_RETRY_AFTER_S
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_S)


class ProviderError(MuxError):
    """A provider call failed, normalized. `native_code` is the provider's own code."""

    def __init__(
        self,
        category: ProviderErrorCategory,
        *,
        retryable: bool,
        native_code: str | None = None,
        operation_id: str | None = None,
        native_message: str | None = None,
        native_error_code: str | None = None,
        native_param: str | None = None,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(
            f"provider error: {category}" + (f" ({native_code})" if native_code else "")
        )
        self.category: ProviderErrorCategory = category
        self.retryable = retryable
        self.native_code = native_code
        self.operation_id = operation_id
        self.native_message = native_message
        self.native_error_code = native_error_code
        self.native_param = native_param
        # A rate limit that refills: seconds until the provider will accept calls again.
        self.retry_after_s = retry_after_s


_TOKENS = re.compile(
    r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+|sk-[A-Za-z0-9_-]+"
    r"|AIza[A-Za-z0-9_-]{20,}|Bearer\s+[^\s\"']+",
    re.IGNORECASE,
)
_URL = re.compile(r"https?://[^\s\"']+")
# A quoted span in a provider's message usually echoes a request value. An escaped
# quote stays inside its span; an unclosed quote masks to the end. A single quote
# opens a span only after a non-word character, so an apostrophe never does.
_QUOTED = re.compile(r"""(?:"|(?<!\w)')""")
_SPAN = {'"': re.compile(r'"(?:[^"\\]|\\.)*(?:"|$)', re.DOTALL)}
_SPAN["'"] = re.compile(r"'(?:[^'\\]|\\.)*(?:'|$)", re.DOTALL)
# A field name Google quotes (`'last_event_id'`) says where, never what: kept.
_FIELD = re.compile(r"[A-Za-z0-9_.\[\]-]{1,64}")


def _mask_quoted(value: str) -> str:
    out: list[str] = []
    at = 0
    while (start := _QUOTED.search(value, at)) is not None:
        quote = start.group()
        span = _SPAN[quote].match(value, start.start())
        assert span is not None  # the opening quote always matches
        inner = span.group()[1:]
        inner = inner[:-1] if inner.endswith(quote) and len(span.group()) > 1 else inner
        kept = quote == "'" and _FIELD.fullmatch(inner) is not None
        out += [value[at : start.start()], quote, inner if kept else "[redacted]", quote]
        at = span.end()
    return "".join(out) + value[at:]


def redact_native_text(
    value: object,
    secrets: Collection[str] = (),
    *,
    identifier: bool = False,
    values: bool = False,
    limit: int = 512,
) -> str | None:
    """A provider's error text that is safe to log, or None.

    Masks known secrets, any 8+ character fragment of one, tokens, API keys and
    URLs. `values` also masks quoted spans, which echo request values
    (prompt text among them), except a quoted field name. `identifier` keeps
    only a bare identifier. The result is one line of at most `limit`
    characters.
    """
    if not isinstance(value, str):
        return None
    masked = [False] * len(value)
    for secret in filter(None, secrets):
        size = min(len(secret), 8)
        for part in {secret[i : i + size] for i in range(len(secret) - size + 1)}:
            start = value.find(part)
            while start >= 0:
                masked[start : start + size] = [True] * size
                start = value.find(part, start + 1)
    # Look for tokens and URLs in the text as it came: a known secret that starts like
    # another token would otherwise hide only the start they share.
    for match in _TOKENS.finditer(value):
        masked[match.start() : match.end()] = [True] * len(match[0])
    for match in _URL.finditer(value):
        if any(masked[match.start() : match.end()]):
            masked[match.start() : match.end()] = [True] * len(match[0])
    value = "".join("\0" if hidden else char for char, hidden in zip(value, masked, strict=True))
    value = re.sub(r"\0+", "[redacted]", value)
    value = _URL.sub("[redacted URL]", value)
    if values:
        value = _mask_quoted(value)
    if identifier and re.fullmatch(r"[A-Za-z0-9_.\[\]-]{1,128}", value) is None:
        return None
    return " ".join(value.split())[:limit]


__all__ = [
    "DEFAULT_RETRY_AFTER_S",
    "MAX_RETRY_AFTER_S",
    "BindingConflict",
    "ContinuityLost",
    "ExtensionVersionError",
    "HistoryNotFound",
    "InvalidConfig",
    "MigrationUnsupported",
    "MuxError",
    "OperationConflict",
    "PROVIDER_ERROR_CATEGORIES",
    "ProviderError",
    "ProviderErrorCategory",
    "ScopeViolation",
    "UnsupportedCapability",
    "bounded_retry_after",
    "redact_native_text",
]
