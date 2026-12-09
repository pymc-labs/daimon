"""What installing the store asks of the operator: the login it connects as, checked by every
process that opens it.

The store's migrations create the group roles and grant only on their own objects. The
operator makes the login the store connects as: LOGIN and no other power, a member of its
three groups and of nothing else. ``check_data_login`` refuses a login set up any other way
and names the statements to run. It audits the read role too. The search by meaning is the
migrate step's (``search_setup``).

The login is a trusted application login with a restricted read role: the check keeps the read
role from carrying more than the views, not the login from running arbitrary SQL.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Literal

from daimon.core.data_store.roles import app_role, reader_role, writer_role
from daimon.core.errors import DaimonError
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

type LoginProblem = Literal[
    "another_database",
    "unknown_database",
    "above_row_rules",
    "extra_powers",
    "extra_groups",
    "missing_groups",
    "unsafe_read_role",
    "no_group",
]
type Membership = Literal["USAGE", "SET"]


__all__ = [
    "DataLoginError",
    "LoginProblem",
    "all_rows",
    "audit_read_role",
    "check_data_login",
    "check_same_database",
    "first_row",
]


async def first_row[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> M | None:
    """The first row ``sql`` returns, parsed into ``model`` by column name, or None."""
    row = (await conn.execute(text(sql), dict(params))).first()
    return None if row is None else model.model_validate(row, from_attributes=True)


async def all_rows[M: BaseModel](
    conn: AsyncConnection, model: type[M], sql: str, params: Mapping[str, object]
) -> list[M]:
    """Every row ``sql`` returns, each parsed into ``model`` by column name."""
    result = await conn.execute(text(sql), dict(params))
    return [model.model_validate(row, from_attributes=True) for row in result]


class DataLoginError(DaimonError, RuntimeError):
    """The store's login is not set up as the store needs; the message says what to run."""

    def __init__(self, code: LoginProblem, detail: str) -> None:
        super().__init__(detail)
        self.code: LoginProblem = code


#: The login, whether it stands above the row rules (a superuser, a login that bypasses them,
#: or one that holds the rights of the tables' owner, who may lift them), and the powers
#: beyond LOGIN it must not have.
_ME = (
    "SELECT rolname AS name, rolsuper OR rolbypassrls OR coalesce(("
    "SELECT pg_has_role(current_user, c.relowner, 'MEMBER') FROM pg_class c "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = 'data' AND c.relname = 'records'), false) AS above_rules, "
    "rolcreaterole AS createrole, rolcreatedb AS createdb, rolreplication AS replication "
    "FROM pg_roles WHERE rolname = current_user"
)
#: Each grant that takes the login beyond its three groups, directly or through one of them:
#: the walk follows the login's memberships and the groups', and stops at the first role
#: outside the three, whose grant is the one to revoke.
_BEYOND_GROUPS = """WITH RECURSIVE reach (member, roleid) AS (
  SELECT m.member, m.roleid FROM pg_auth_members m
   WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
  UNION
  SELECT m.member, m.roleid FROM reach r
    JOIN pg_roles g ON g.oid = r.roleid AND g.rolname = ANY (CAST(:groups AS text[]))
    JOIN pg_auth_members m ON m.member = r.roleid
)
SELECT DISTINCT parent.rolname AS parent, child.rolname AS child FROM reach r
  JOIN pg_roles parent ON parent.oid = r.roleid
  JOIN pg_roles child ON child.oid = r.member
 WHERE parent.rolname <> ALL (CAST(:groups AS text[]))
 ORDER BY child, parent"""


class _Login(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    above_rules: bool
    createrole: bool
    createdb: bool
    replication: bool

    def extra_powers(self) -> list[str]:
        """The attributes that undo each power beyond LOGIN, as ``ALTER ROLE`` words."""
        held = (
            ("NOCREATEROLE", self.createrole),
            ("NOCREATEDB", self.createdb),
            ("NOREPLICATION", self.replication),
        )
        return [word for word, on in held if on]


class _Edge(BaseModel):
    model_config = ConfigDict(frozen=True)

    parent: str
    child: str


class _ReadRole(BaseModel):
    model_config = ConfigDict(frozen=True)

    powers: bool
    member: bool


async def check_data_login(engine: AsyncEngine) -> None:
    """Refuse a store login that skips row rules, holds a power beyond LOGIN, belongs to a role
    beyond its three groups (itself or through one of them) or lacks one of them, and a read
    role that is a member of any role or may create roles, naming the statements that fix it."""
    async with engine.connect() as conn:
        me = await first_row(
            conn,
            _Login,
            _ME,
            {},
        )
        if me is None:
            raise DataLoginError("no_group", "the login the store connects as has no role row")
        if me.above_rules:
            raise DataLoginError(
                "above_row_rules",
                f"The data store's database login {me.name} is a superuser, bypasses row "
                "security or owns the store's tables, so no read rule would hold. Make a login "
                "with NOSUPERUSER NOBYPASSRLS, owning nothing, for the data store.",
            )
        groups = (app_role(), writer_role(), reader_role())
        beyond = await all_rows(conn, _Edge, _BEYOND_GROUPS, {"groups": list(groups)})
        missing = await _missing_grants(conn, me.name)
        await audit_read_role(conn, reader_role())
    problems: list[tuple[LoginProblem, str, list[str]]] = [
        (
            "extra_powers",
            "may create roles or databases, or replicate",
            [f"ALTER ROLE {me.name} {' '.join(me.extra_powers())};"] if me.extra_powers() else [],
        ),
        (
            "extra_groups",
            "is a member of a role beyond its three groups, itself or through one of them",
            [f"REVOKE {edge.parent} FROM {edge.child};" for edge in beyond],
        ),
        ("missing_groups", "is missing a group", missing),
    ]
    found: list[tuple[LoginProblem, str, list[str]]] = [p for p in problems if p[2]]
    if found:
        raise DataLoginError(
            found[0][0],
            f"The data store's database login {me.name} "
            + "; it ".join(what for _, what, _ in found)
            + ". As a superuser or the migration login, run:\n  "
            + "\n  ".join(statement for _, _, run in found for statement in run),
        )


async def _missing_grants(conn: AsyncConnection, me: str) -> list[str]:
    """The statements that give ``me`` the groups it lacks, as it must hold each."""
    missing: list[str] = []
    for group in (app_role(), writer_role()):
        if not await _has(conn, me, group, "USAGE"):
            missing.append(f"GRANT {group} TO {me};")
    reader = reader_role()
    if not await _has(conn, me, reader, "SET") or await _has(conn, me, reader, "USAGE"):
        missing.append(f"GRANT {reader} TO {me} WITH INHERIT FALSE, SET TRUE;")
    return missing


async def audit_read_role(conn: AsyncConnection, reader: str) -> None:
    """The read role every read switches to holds the views and nothing else: it is a member of
    no role, cannot log in, create roles or databases, and is not above row rules."""
    found = await first_row(
        conn,
        _ReadRole,
        "SELECT rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolcanlogin "
        "OR rolreplication AS powers, EXISTS (SELECT 1 FROM pg_auth_members m "
        "WHERE m.member = r.oid) AS member FROM pg_roles r WHERE r.rolname = :r",
        {"r": reader},
    )
    if found is None:
        raise DataLoginError(
            "no_group",
            f"The group {reader} does not exist: run the migrations (alembic upgrade head) first.",
        )
    if found.powers or found.member:
        raise DataLoginError(
            "unsafe_read_role",
            f"The data store's read role {reader} carries more than its views: it may log in, "
            "create roles or databases, skips row security, or is a member of another role. "
            f"As the database owner, run ALTER ROLE {reader} NOLOGIN NOCREATEROLE NOCREATEDB "
            "NOBYPASSRLS, and revoke every role granted to it.",
        )


class _Database(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    oid: int
    started: datetime


_DATABASE = (
    "SELECT current_database() AS name, d.oid::bigint AS oid, "
    "pg_postmaster_start_time() AS started FROM pg_database d "
    "WHERE d.datname = current_database()"
)


async def _database(engine: AsyncEngine) -> _Database | None:
    async with engine.connect() as conn:
        return await first_row(conn, _Database, _DATABASE, {})


async def check_same_database(main: AsyncConnection, store: AsyncEngine) -> None:
    """Refuse a store login that reaches another database than Daimon's own, ``main`` (a
    connection of main's own, as its sessions reach the database): a read binds main's
    per-room rules only when it reads them in its own transaction, so the store must live
    beside them. The two must name one database (its name and oid) on one running server (its
    start time); a database either side cannot name is never the same one."""
    mine = await first_row(main, _Database, _DATABASE, {})
    theirs = await _database(store)
    if mine is None or theirs is None or mine != theirs:
        where = "nothing" if theirs is None else f"database {theirs.name}"
        raise DataLoginError(
            "another_database",
            f"DAIMON_DATA_STORE__URL reaches {where}, not Daimon's own database"
            f"{'' if mine is None else f' ({mine.name})'}. Point it at Daimon's database, "
            "on the same server, as the data store's login.",
        )


class _Held(BaseModel):
    model_config = ConfigDict(frozen=True)

    held: bool | None


async def _has(conn: AsyncConnection, me: str, group: str, how: Membership) -> bool:
    found = await first_row(
        conn,
        _Held,
        "SELECT pg_has_role(:m, r.oid, :h) AS held FROM pg_roles r WHERE r.rolname = :g",
        {"m": me, "g": group, "h": how},
    )
    if found is None:
        raise DataLoginError(
            "no_group",
            f"The group {group} does not exist: run the migrations (alembic upgrade head) first.",
        )
    return found.held is True
