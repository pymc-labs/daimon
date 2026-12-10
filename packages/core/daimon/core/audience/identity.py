"""A person's whole identity and the workspace file's groups, read inside a decision's own
transaction in one statement.

A read decides with more than the rooms a person reads: the outside accounts linked to them
(`account_identities`), their command-line principals and the groups of the applied file's
head revision. ``load_identity_facts`` reads all of these, and the file's reader lines and
add-on families, for the asker and every listed reader of the room at once, in ONE statement:
under READ COMMITTED a statement has one snapshot, so one decision never mixes a link from
before a change with a group from after it. Nothing is cached; a change committed before the
statement holds for that read, and nothing goes stale after it.

A person's chat key resolves to an account by one unique lookup: the workspace, then its
principal by platform and user id. A key that resolves to no account holds nothing more, so
an unresolved reader keeps only their room keys and vetoes personal and group content in a
room they read.

The statement reads only the workspace views in `data` (``data.ws_*``), which show the
workspace the transaction names (``scope``): name it first, or nothing is found. The views
stop a query that forgot its filter; they are not a wall against a process that holds the
store's login.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Literal

from daimon.core.audience.access import group_holder, person_holder
from daimon.core.audience.context import AudienceContext
from daimon.core.ids import AccountId, HolderKey, IdentityRef, TenantId, cli_identity
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["FamilyBinding", "IdentityFacts", "load_identity_facts"]

#: The one statement. Each row is one fact: an asked person's account, outside account,
#: command-line principal or group (by the person's place ``n`` in the keys asked), the head
#: revision, a reader line (``<family>:<label>`` to a group) or a family's binding.
_FACTS = """
WITH asked (provider, subject, n) AS (
  SELECT * FROM unnest(CAST(:providers AS text[]), CAST(:subjects AS text[])) WITH ORDINALITY
),
who AS (
  SELECT a.n, p.account_id
    FROM asked a
    JOIN data.ws_tenants t ON t.id = :t AND t.platform = a.provider
    JOIN data.ws_principals p
      ON p.tenant_id = t.id AND p.platform = t.platform AND p.external_id = a.subject
),
head AS (SELECT revision, body, groups, readers FROM data.ws_file_head WHERE tenant_id = :t)
SELECT 'account' AS kind, w.n, w.account_id,
       CAST(NULL AS text) AS a, CAST(NULL AS text) AS b, CAST(NULL AS text) AS c FROM who w
UNION ALL
SELECT 'link', w.n, NULL, i.provider, i.namespace, i.subject
  FROM who w JOIN data.ws_identities i ON i.tenant_id = :t AND i.account_id = w.account_id
UNION ALL
SELECT 'cli', w.n, NULL, c.os_user, NULL, NULL
  FROM who w JOIN data.ws_cli_principals c ON c.tenant_id = :t AND c.account_id = w.account_id
UNION ALL
SELECT 'group', w.n, NULL, g.key, NULL, NULL
  FROM who w CROSS JOIN head h CROSS JOIN LATERAL jsonb_each(h.groups) g
 WHERE g.value ? CAST(w.account_id AS text)
UNION ALL
SELECT 'revision', NULL, NULL, CAST(h.revision AS text), NULL, NULL FROM head h
UNION ALL
SELECT 'label', NULL, NULL, r.key, g.value, NULL
  FROM head h CROSS JOIN LATERAL jsonb_each(h.readers) r
 CROSS JOIN LATERAL jsonb_array_elements_text(r.value) g
UNION ALL
SELECT 'family', NULL, NULL, f ->> 'key', f ->> 'connection', coalesce(f ->> 'namespace', '')
  FROM head h CROSS JOIN LATERAL jsonb_array_elements(h.body -> 'tool_families') f
"""


@dataclass(frozen=True, slots=True)
class FamilyBinding:
    """Where the file sends one add-on family in this workspace: the operator's connection
    and the namespace its outside accounts are in. Compared whole."""

    connection: str
    namespace: str


@dataclass(frozen=True, slots=True)
class IdentityFacts:
    """One decision's facts, all from one statement.

    ``accounts``: the account each asked person resolves to (absent: none). ``keys``: the
    holder keys each resolved person holds beside their rooms: their own chat key, each
    linked outside account, each command-line principal and each group of the head.
    ``links``: each resolved person's linked outside accounts. ``revision``: the head
    revision of the file (None before the first apply). ``labels``: ``<family>:<label>`` to
    the groups that read it. ``families``: each family the head names, by its key."""

    accounts: Mapping[IdentityRef, AccountId] = field(default_factory=dict[IdentityRef, AccountId])
    keys: Mapping[IdentityRef, frozenset[HolderKey]] = field(
        default_factory=dict[IdentityRef, frozenset[HolderKey]]
    )
    revision: int | None = None
    labels: Mapping[str, frozenset[HolderKey]] = field(
        default_factory=dict[str, frozenset[HolderKey]]
    )
    families: Mapping[str, FamilyBinding] = field(default_factory=dict[str, FamilyBinding])
    links: Mapping[IdentityRef, frozenset[IdentityRef]] = field(
        default_factory=dict[IdentityRef, frozenset[IdentityRef]]
    )

    def of(self, who: IdentityRef) -> frozenset[HolderKey]:
        """The holder keys ``who`` holds beside their rooms; none when they resolve to no
        account."""
        return self.keys.get(who, frozenset())

    def account_at(self, who: IdentityRef, provider: str, namespace: str) -> IdentityRef | None:
        """``who``'s linked account at ``provider`` in ``namespace``; a person holds at most
        one there. None when they hold none, or resolve to no account."""
        found = (
            link
            for link in self.links.get(who, ())
            if (link.provider, link.namespace) == (provider, namespace)
        )
        return next(found, None)

    def readers_of(self, family: str, label: str) -> frozenset[HolderKey]:
        """The groups that read a family's shared label; none when no reader line names it."""
        return self.labels.get(f"{family}:{label}", frozenset())

    def grants_within(self, other: IdentityFacts) -> bool:
        """Whether ``other`` grants all these facts grant: each person resolves to the same
        account and holds each key they held (their links, command-line principals and
        groups), each reader line reaches each group it reached, and each add-on family is
        bound where it was. A head revision that changes nothing of these grants as much.
        Every reader line and family of the file is compared, ones the read did not use too, so
        narrowing any of them during a read refuses it: safe, rare, and simple on purpose."""
        return (
            all(other.accounts.get(who) == account for who, account in self.accounts.items())
            and all(held <= other.of(who) for who, held in self.keys.items())
            and all(
                groups <= other.labels.get(name, frozenset())
                for name, groups in self.labels.items()
            )
            and all(other.families.get(key) == bound for key, bound in self.families.items())
        )

    def widened(self, audience: AudienceContext) -> AudienceContext:
        """``audience`` with the asker and each listed reader holding their whole identity
        too. A reader with no key (a room's population) keeps the room's own key alone."""
        readers = audience.room_readers
        if readers is not None:
            readers = tuple(
                reader
                if reader.key is None
                else replace(reader, held=reader.held | self.of(reader.key))
                for reader in readers
            )
        return replace(audience, held=audience.held | self.of(audience.asker), room_readers=readers)


class _Fact(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: Literal["account", "link", "cli", "group", "revision", "label", "family"]
    n: int | None
    account_id: AccountId | None
    a: str | None
    b: str | None
    c: str | None


@dataclass
class _Gathered:
    """The facts as the statement's rows arrive, before they are frozen."""

    accounts: dict[IdentityRef, AccountId] = field(default_factory=dict[IdentityRef, AccountId])
    keys: dict[IdentityRef, set[HolderKey]] = field(
        default_factory=dict[IdentityRef, set[HolderKey]]
    )
    revision: int | None = None
    labels: dict[str, set[HolderKey]] = field(default_factory=dict[str, set[HolderKey]])
    families: dict[str, FamilyBinding] = field(default_factory=dict[str, FamilyBinding])
    links: dict[IdentityRef, set[IdentityRef]] = field(
        default_factory=dict[IdentityRef, set[IdentityRef]]
    )

    def add(self, fact: _Fact, tenant_id: TenantId, asked: Sequence[IdentityRef]) -> None:
        who = asked[fact.n - 1] if fact.n is not None else None
        a, b, c = fact.a or "", fact.b or "", fact.c or ""
        match fact.kind:
            case "account" if who is not None and fact.account_id is not None:
                self.accounts[who] = fact.account_id
                self.keys.setdefault(who, set()).add(person_holder(who))
            case "link" if who is not None:
                link = IdentityRef(a, b, c)
                self.keys.setdefault(who, set()).add(person_holder(link))
                self.links.setdefault(who, set()).add(link)
            case "cli" if who is not None:
                self.keys.setdefault(who, set()).add(person_holder(cli_identity(tenant_id, a)))
            case "group" if who is not None:
                self.keys.setdefault(who, set()).add(group_holder(a))
            case "revision":
                self.revision = int(a)
            case "label":
                self.labels.setdefault(a, set()).add(group_holder(b))
            case "family":
                self.families[a] = FamilyBinding(b, c)
            case _:
                raise ValueError(f"a facts row the statement does not make: {fact!r}")

    def facts(self) -> IdentityFacts:
        return IdentityFacts(
            self.accounts,
            {who: frozenset(held) for who, held in self.keys.items()},
            self.revision,
            {label: frozenset(groups) for label, groups in self.labels.items()},
            self.families,
            {who: frozenset(links) for who, links in self.links.items()},
        )


async def load_identity_facts(
    conn: AsyncConnection, tenant_id: TenantId, keys: Sequence[IdentityRef]
) -> IdentityFacts:
    """The facts of the people ``keys`` names in workspace ``tenant_id``, read in one
    statement on ``conn``, inside its transaction, which must have named that workspace
    (``scope``)."""
    asked = list(dict.fromkeys(keys))
    rows = await conn.execute(
        text(_FACTS),
        {
            "t": tenant_id,
            "providers": [who.provider for who in asked],
            "subjects": [who.subject for who in asked],
        },
    )
    gathered = _Gathered()
    for row in rows.mappings():
        gathered.add(_Fact.model_validate(dict(row)), tenant_id, asked)
    return gathered.facts()
