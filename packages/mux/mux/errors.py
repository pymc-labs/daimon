"""Mux errors. Failures propagate as exceptions, never sentinel returns.

The taxonomy lives in `mux.contracts.errors`; this module is its stable
import path.
"""

from __future__ import annotations

from mux.contracts.errors import (
    CERTIFICATE_UNVERIFIED,
    PROVIDER_ERROR_CATEGORIES,
    BindingConflict,
    ContinuityLost,
    ExtensionVersionError,
    HistoryNotFound,
    InvalidConfig,
    MigrationUnsupported,
    MuxError,
    OperationConflict,
    ProviderError,
    ProviderErrorCategory,
    ScopeViolation,
    UnsupportedCapability,
    certificate_unverified,
)


class ContainmentRefused(ScopeViolation):
    """A dispatch check refused an outbound operation before it was sent."""

    before_dispatch: bool = False
    """Set by the driver alone, where it asks about a request before it posts it: nothing was
    sent. Without it nothing is known, since a check is also told of what was made."""


__all__ = [
    "CERTIFICATE_UNVERIFIED",
    "PROVIDER_ERROR_CATEGORIES",
    "BindingConflict",
    "ContainmentRefused",
    "ContinuityLost",
    "ExtensionVersionError",
    "HistoryNotFound",
    "InvalidConfig",
    "MigrationUnsupported",
    "MuxError",
    "OperationConflict",
    "ProviderError",
    "ProviderErrorCategory",
    "ScopeViolation",
    "UnsupportedCapability",
    "certificate_unverified",
]
