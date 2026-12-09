"""Access expressions: who may read a record, as an AND of OR clauses of holder keys.

A holder key (`daimon.core.ids.HolderKey`) is a string, so the data store's rows and the
read rule share one form:

    public          anyone at all
    g:<key>         a workspace group
    p:<identity>    one identity, ``<provider>:<namespace>:<subject>``
    r:<room>        whoever reads that room now and sees its whole history
    in:<room>       satisfied only while the answer is shown in that room

There is no NOT. This is the narrow form the data store needs to intern and store an
expression; the audience pieces extend it (checking a room key's shape, time-qualified
room keys, meet, implication).
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

from daimon.core.errors import DaimonError
from daimon.core.ids import HolderKey, SourceId
from pydantic import TypeAdapter, ValidationError

__all__ = [
    "MAX_STORED_CLAUSES",
    "NOBODY_EXPR",
    "PUBLIC",
    "PUBLIC_EXPR",
    "AccessExpr",
    "BadAccessExpr",
    "HolderKey",
    "valid_holder",
]

PUBLIC: HolderKey = "public"
MAX_STORED_CLAUSES = 8
"""The most clauses a stored expression holds: the store's format allows no more
(``data.access_exprs.n_clauses``)."""

_HOLDER_RE = re.compile(
    r"^(public|g:[^\s]+|p:[a-z]+:[^:\s]*:[^\s]+|r:[^\s@]+(@\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)?|in:[^\s@]+)$"
)
_CLAUSES = TypeAdapter(list[list[str]])


class BadAccessExpr(DaimonError, ValueError):
    """Text that cannot make an access expression; `code` names the rule it breaks."""

    def __init__(self, code: Literal["bad_holder", "not_clauses"], detail: str) -> None:
        super().__init__(detail)
        self.code: Literal["bad_holder", "not_clauses"] = code


def valid_holder(holder: str) -> bool:
    return _HOLDER_RE.match(holder) is not None


@dataclass(frozen=True, slots=True)
class AccessExpr:
    """AND of ORs, always canonical: build one with ``of``."""

    clauses: frozenset[frozenset[HolderKey]]

    @staticmethod
    def of(*clauses: Iterable[HolderKey]) -> AccessExpr:
        cs = [frozenset(c) for c in clauses]
        for clause in cs:
            for holder in clause:
                if not valid_holder(holder):
                    raise BadAccessExpr("bad_holder", f"bad holder key {holder!r}")
        # A clause holding "public" is true for every viewer, so it drops out.
        cs = [c for c in cs if PUBLIC not in c]
        if not cs:
            return PUBLIC_EXPR
        if any(not c for c in cs):
            return NOBODY_EXPR  # an empty clause can never be met
        uniq = set(cs)
        return AccessExpr(frozenset(c for c in uniq if not any(o < c for o in uniq)))

    def ordered(self) -> list[list[HolderKey]]:
        return sorted(sorted(c) for c in self.clauses)

    def canonical_json(self) -> str:
        return json.dumps(self.ordered(), separators=(",", ":"))

    def key_hash(self, source_id: SourceId) -> bytes:
        """The interning key: one per workspace, source and canonical form."""
        return hashlib.sha256(f"{source_id}\n{self.canonical_json()}".encode()).digest()

    @property
    def storable(self) -> bool:
        """The store holds no time-qualified room key and at most 8 clauses."""
        return len(self.clauses) <= MAX_STORED_CLAUSES and all(
            "@" not in h for c in self.clauses for h in c if h.startswith("r:")
        )

    def allows(self, held: Iterable[HolderKey]) -> bool:
        """True when a reader holding ``held`` (and ``public``) has a holder in every clause."""
        have = {*held, PUBLIC}
        return all(not have.isdisjoint(clause) for clause in self.clauses)

    @staticmethod
    def from_json(text: str | list[list[str]]) -> AccessExpr:
        """The expression a ``canonical_json`` text, or its parsed lists, describes."""
        try:
            if isinstance(text, str):
                clauses = _CLAUSES.validate_json(text, strict=True)
            else:
                clauses = _CLAUSES.validate_python(text, strict=True)
        except ValidationError as exc:
            raise BadAccessExpr(
                "not_clauses", "an expression is a list of clauses, each a list of holder keys"
            ) from exc
        return AccessExpr.of(*clauses)


PUBLIC_EXPR = AccessExpr(frozenset({frozenset({PUBLIC})}))
NOBODY_EXPR = AccessExpr(frozenset({frozenset()}))
