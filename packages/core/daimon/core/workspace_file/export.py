"""Export the head revision as a file an operator edits and plans again.

Each person is written as their platform id, with the name they were last seen with as a
comment (display text only), so a file edited from an export keeps its members across any
rename or reused username.
"""

from __future__ import annotations

from collections.abc import Iterable

from daimon.core.errors import DaimonError
from daimon.core.ids import TenantId
from daimon.core.stores import platform_names
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.workspace_file.lines import FamilyLine
from pydantic import TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession

#: The export's first line: what it leaves out.
LEAVES_OUT = (
    "# Only this file's lines: channel rules, team rooms and roles are set elsewhere "
    "and are not shown here."
)

_FAMILIES: TypeAdapter[tuple[FamilyLine, ...]] = TypeAdapter(tuple[FamilyLine, ...])


class NoFile(DaimonError):
    """The workspace has no applied file, or no longer exists."""


def _printable(char: str) -> bool:
    """Whether YAML reads `char` back as itself inside a double-quoted scalar: printable,
    and not a line break that YAML would fold."""
    code = ord(char)
    return (
        0x20 <= code <= 0x7E
        or (0xA0 <= code <= 0xD7FF and code not in (0x2028, 0x2029))
        or 0xE000 <= code <= 0xFFFD
        or code >= 0x10000
    )


def quoted(text: str) -> str:
    """`text` as a YAML double-quoted scalar that reads back as `text`."""
    out: list[str] = []
    for c in text:
        if c in '\\"':
            out.append("\\" + c)
        elif _printable(c):
            out.append(c)
        else:
            out.append(f"\\u{ord(c):04x}")
    return '"' + "".join(out) + '"'


def _comment(name: str | None) -> str:
    return "" if not name else "  # " + " ".join(name.split())


def _list(items: Iterable[str]) -> str:
    return "[" + ", ".join(quoted(item) for item in items) + "]"


async def export_file(session: AsyncSession, tenant_id: TenantId) -> str:
    """The workspace's head revision as a file: its first line says what the file leaves
    out, each person is `<platform>:<user id>` with their name as a comment, and `parent` is
    the head, so the export plans as the next revision once edited."""
    workspace = await revisions.workspace_key(session, tenant_id=tenant_id)
    if workspace is None:
        raise NoFile("That workspace no longer exists.")
    platform = workspace.platform
    head = await revisions.head(session, tenant_id=tenant_id)
    if head is None:
        raise NoFile(f"{workspace.key()} has no applied file yet.")
    accounts = {a for held in head.groups.values() for a in held}
    ids = await revisions.platform_ids(
        session, tenant_id=tenant_id, platform=platform, account_ids=accounts
    )
    names = await platform_names.get_user_names(
        session, tenant_id=tenant_id, platform=platform, user_ids=list(ids.values())
    )
    line = "workspace"  # the file's first line, by its key
    out = [
        LEAVES_OUT,
        f"{line}: {quoted(workspace.key())}",
        f"parent: {head.revision}",
    ]
    out.append("groups:" if head.groups else "groups: {}")
    for group in sorted(head.groups):
        held = [a for a in head.groups[group] if a in ids]
        out.append(f"  {quoted(group)}:")
        out.append("    people:" if held else "    people: []")
        for account in held:
            user = ids[account]
            known = names.get(user)
            label = None if known is None else known.handle or known.display_name
            out.append(f"      - {quoted(f'{platform}:{user}')}{_comment(label)}")
        if len(held) < len(head.groups[group]):
            out.append("      # a member with no platform id here is left out")
    families = _FAMILIES.validate_python(head.body.get("tool_families") or [])
    out.append("tool_families:" if families else "tool_families: []")
    for family in families:
        out += [
            f"  - key: {quoted(family.key)}",
            f"    connection: {quoted(family.connection)}",
            f"    namespace: {quoted(family.namespace)}",
            "    readers:" if family.readers else "    readers: {}",
        ]
        for label, reader in family.readers.items():
            out += [
                f"      {quoted(label)}:",
                f"        groups: {_list(reader.groups)}",
                f"        why: {quoted(reader.why)}",
            ]
    return "\n".join(out) + "\n"
