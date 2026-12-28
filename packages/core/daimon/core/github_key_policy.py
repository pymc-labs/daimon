"""One GitHub credential policy for stored key names and delivered key files."""

from __future__ import annotations

import re
from typing import Final

# These names were already reserved before personal access was added. Keep the
# storage refusal and the key-file rule on the same definition.
LEGACY_RESERVED_GITHUB_KEYS: Final = frozenset({"GH_TOKEN", "GITHUB_TOKEN"})
PERSON_GITHUB_KEY_NAMES: Final = LEGACY_RESERVED_GITHUB_KEYS | frozenset(
    {"GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "GITHUB_PAT", "GH_PAT"}
)
# https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/about-authentication-to-github#githubs-token-formats
GITHUB_TOKEN_VALUE: Final = re.compile(
    r"(?:ghp_|gho_|ghu_|ghs_|ghr_|github_pat_)[A-Za-z0-9_.-]{20,}"
)


def normalise_github_key_name(name: str) -> str:
    """Use one spelling for comparisons while keeping the stored name intact."""
    return name.upper()


def legacy_reserved_github_name(name: str) -> bool:
    """The serializer's case-insensitive hard denial, shared with storage."""
    return normalise_github_key_name(name) in LEGACY_RESERVED_GITHUB_KEYS


def legacy_delivery_github_name(name: str) -> bool:
    """Main's exact-name prefilter, before the serializer's case-insensitive denial."""
    return name in LEGACY_RESERVED_GITHUB_KEYS


def personal_github_key(name: str, value: str) -> bool:
    """Match a GitHub key by case-insensitive name or token-shaped value."""
    return (
        normalise_github_key_name(name) in PERSON_GITHUB_KEY_NAMES
        or GITHUB_TOKEN_VALUE.search(value) is not None
    )
