"""What installing the store asks of the operator, of the migrate step and of the server.

The store's migrations create the group roles and grant only on their own objects. The
operator makes the login the store connects as: LOGIN and no other power, a member of its
three groups and of nothing else. ``check_data_login`` refuses a login set up any other way
and names the statements to run. It audits the read role too.

The deploy's migrate step adds the objects the installed extensions allow, as the migration
login: Alembic's environment runs ``migrate_step`` (the ``daimon.migrate_steps`` entry point)
after every online run, so a migration head plus the installed extensions decide the schema.
Where pgvector is installed, ``install_optional`` adds the search by meaning; elsewhere it
adds nothing. The server only checks: it runs without the search by meaning where the step
did not add it (``has_vector_search``).

The login is a trusted application login with a restricted read role: the check keeps the read
role from carrying more than the views, not the login from running arbitrary SQL.
"""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Literal

from daimon.core.errors import DaimonError
from daimon.data.embed import EMBEDDING_WIDTH
from daimon.data.store.read import sql_state
from daimon.data.store.roles import (
    app_role,
    reader_role,
    role_prefix,
    view_owner_role,
    writer_role,
)
from daimon.data.store.search import VECTOR_SEARCH, VECTORS_VIEW
from daimon.data.store.write import all_rows, first_row
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

log: BoundLogger = get_logger(__name__)

DIMENSIONS = EMBEDDING_WIDTH
"""The width of the embedding column the migrate step adds."""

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


# --- The migrate step: the search by meaning, where pgvector is installed --------------------

#: How long the step waits for a lock before it gives up and changes nothing: the same as
#: every migration, or the session's own setting where that is shorter.
LOCK_WAIT = timedelta(seconds=5)
#: One step at a time: a second migrate run waits for the first, within ``LOCK_WAIT``.
_STEP_LOCK = "SELECT pg_advisory_xact_lock(hashtext('daimon.data.search_by_meaning'))"

type SetupProblem = Literal["lock_timeout", "unexpected_column", "schema_usage"]


class SearchSetupError(DaimonError, RuntimeError):
    """The migrate step could not add the search by meaning, and changed nothing; the message
    says why and what to run."""

    def __init__(self, code: SetupProblem, detail: str) -> None:
        super().__init__(detail)
        self.code: SetupProblem = code


def _function(schema: str) -> str:
    """The search by meaning, with the extension's schema in every name that needs it: it runs
    with its caller's rights and reads only the views, like ``data.search_text``, and takes the
    query as text, so its caller need not know where the extension lives. A chunk whose
    distance is undefined (an embedding of all zeros, which no write through
    ``embed_pending`` makes) has no meaning to rank and is left out."""
    return f"""
  SELECT h.record_id, h.title, h.chunk_text, h.score FROM (
    SELECT DISTINCT ON (r.id) r.id AS record_id, r.title, c.text AS chunk_text,
           CAST(1 - (v.embedding OPERATOR({schema}.<=>) query.q) AS real) AS score, c.ord
      FROM {VECTORS_VIEW} v
      JOIN data.chunks_v c ON c.id = v.id
      JOIN data.records_v r ON r.id = c.record_id,
      LATERAL (SELECT CAST(search_vectors.q AS {schema}.vector) AS q) query
     WHERE v.embedding IS NOT NULL
       AND (v.embedding OPERATOR({schema}.<=>) query.q) <> 'NaN'
     ORDER BY r.id, score DESC, c.ord) h
  ORDER BY h.score DESC, h.title, h.record_id
  LIMIT greatest(lim, 0)
"""


_CREATE_FUNCTION = (
    "CREATE FUNCTION data.search_vectors(q text, lim integer) "
    "RETURNS TABLE (record_id uuid, title text, chunk_text text, score real) "
    "LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $search$"
    "{body}$search$"
)
#: Each grant on an object, but its owner's, as `role=PRIVILEGE`, in order.
_GRANTS = (
    "(SELECT string_agg(g.who || '=' || g.privilege_type, ',' ORDER BY g.who, g.privilege_type) "
    "FROM (SELECT CASE WHEN x.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END "
    "AS who, x.privilege_type FROM aclexplode(coalesce({acl}, acldefault('{kind}', {owner}))) x "
    "WHERE x.grantee <> {owner}) g)"
)
#: What the step finds: the extension's schema, whether the search by words is migrated, the
#: column's type, and the view and the function as the step compares them with its own.
_STATE = f"""SELECT
  (SELECT quote_ident(n.nspname) FROM pg_extension e
     JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector') AS schema_name,
  to_regprocedure('data.search_text(text, integer)') IS NOT NULL AS searched,
  (SELECT format('%I.%I(%s)', n.nspname, t.typname, a.atttypmod) FROM pg_attribute a
     JOIN pg_type t ON t.oid = a.atttypid JOIN pg_namespace n ON n.oid = t.typnamespace
    WHERE a.attrelid = to_regclass('data.chunks') AND a.attname = 'embedding'
      AND NOT a.attisdropped) AS column_type,
  (SELECT concat_ws('|', pg_get_userbyid(c.relowner), array_to_string(c.reloptions, ','),
     (SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_attribute a
       WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
     (SELECT string_agg(DISTINCT format('%I.%I', rn.nspname, rc.relname), ',')
        FROM pg_rewrite w JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass
         AND d.objid = w.oid AND d.refclassid = 'pg_class'::regclass
        JOIN pg_class rc ON rc.oid = d.refobjid JOIN pg_namespace rn ON rn.oid = rc.relnamespace
       WHERE w.ev_class = c.oid AND d.refobjid <> c.oid),
     {_GRANTS.format(acl="c.relacl", kind="r", owner="c.relowner")})
     FROM pg_class c WHERE c.oid = to_regclass('{VECTORS_VIEW}')) AS view_state,
  (SELECT concat_ws('|', p.prosecdef, p.provolatile, l.lanname, pg_get_function_result(p.oid),
     array_to_string(p.proconfig, ','),
     {_GRANTS.format(acl="p.proacl", kind="f", owner="p.proowner")}, p.prosrc)
     FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
    WHERE p.oid = to_regprocedure('{VECTOR_SEARCH}')) AS function_state"""


class _ArmState(BaseModel):
    model_config = ConfigDict(frozen=True)

    schema_name: str | None
    searched: bool
    column_type: str | None
    view_state: str | None
    function_state: str | None


class _Usage(BaseModel):
    model_config = ConfigDict(frozen=True)

    usage: bool


class _Setting(BaseModel):
    model_config = ConfigDict(frozen=True)

    ms: int


def _row[M: BaseModel](
    conn: Connection, model: type[M], sql: str, params: Mapping[str, object]
) -> M | None:
    row = conn.execute(text(sql), dict(params)).first()
    return None if row is None else model.model_validate(row, from_attributes=True)


def _expected_view() -> str:
    return (
        f"{view_owner_role()}|security_barrier=true|id,record_id,embedding|data.chunks|"
        f"{reader_role()}=SELECT"
    )


def _expected_function(schema: str) -> str:
    return (
        "f|s|sql|TABLE(record_id uuid, title text, chunk_text text, score real)|"
        f"search_path=pg_catalog, pg_temp|{reader_role()}=EXECUTE|{_function(schema)}"
    )


def _bound_lock_wait(conn: Connection) -> str:
    """Wait for a lock at most ``LOCK_WAIT``, or the session's own limit where it is shorter,
    until the transaction ends. Returns the setting it replaced."""
    found = _row(
        conn,
        _Setting,
        "SELECT CAST(setting AS integer) AS ms FROM pg_settings WHERE name = 'lock_timeout'",
        {},
    )
    own = int(LOCK_WAIT / timedelta(milliseconds=1))
    current = 0 if found is None else found.ms
    wait = own if current <= 0 else min(own, current)
    conn.execute(text("SELECT set_config('lock_timeout', :v, true)"), {"v": f"{wait}ms"})
    return f"{current}ms"


def _add_column(conn: Connection, schema: str, found: str | None) -> list[str]:
    want = f"{schema}.vector({DIMENSIONS})"
    if found == want:
        return []
    if found is not None:
        raise SearchSetupError(
            "unexpected_column",
            f"data.chunks.embedding is {found}, not {want}: the search by meaning was not "
            "added. Drop that column, or make it the step's type, and migrate again.",
        )
    # No default: Postgres adds the column without rewriting the table.
    conn.execute(text(f"ALTER TABLE data.chunks ADD COLUMN embedding {want}"))
    return ["column"]


def _grant_usage(conn: Connection, schema: str) -> list[str]:
    """The migration login names the extension's type and operator in what it makes, the read
    role ranks with them and the writer casts to the type, so each needs USAGE on the
    extension's schema. The step grants it where the login may; elsewhere the schema's owner
    runs the grant the refusal names, before anything is made."""
    me = _row(conn, _Name, "SELECT CAST(current_user AS text) AS name", {})
    roles = [r for r in (me.name if me else "", reader_role(), writer_role()) if r]
    lacking = [role for role in roles if not _uses(conn, role, schema)]
    refused = SearchSetupError(
        "schema_usage",
        f"The migration login may not use or grant USAGE on schema {schema}, where pgvector "
        f"lives, so the search by meaning was not added. As that schema's owner, run "
        f"GRANT USAGE ON SCHEMA {schema} TO {', '.join(lacking)}; then migrate again.",
    )
    if me is None or me.name in lacking:
        raise refused
    for role in lacking:
        try:
            conn.execute(text(f"GRANT USAGE ON SCHEMA {schema} TO {role}"))
        except DBAPIError as exc:
            if sql_state(exc) != "42501":
                raise
            raise refused from exc
        # A login that holds USAGE without the right to pass it on is only warned.
        if not _uses(conn, role, schema):
            raise refused
    return [f"usage:{role}" for role in lacking]


class _Name(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str


def _uses(conn: Connection, role: str, schema: str) -> bool:
    held = _row(
        conn,
        _Usage,
        "SELECT has_schema_privilege(CAST(:r AS name), CAST(:s AS regnamespace), 'USAGE') AS usage",
        {"r": role, "s": schema},
    )
    return held is not None and held.usage


def _make_view(conn: Connection, found: str | None) -> list[str]:
    """The view of the chunks' embeddings belongs to the role whose row policy guards
    ``data.chunks`` (the store's migration lends it), so it shows a reader exactly the rows
    ``data.chunks_v`` shows. Remade when it is anything else: the schema's owner may drop it."""
    if found == _expected_view():
        return []
    owner, reader = view_owner_role(), reader_role()
    for statement in (
        f"DROP VIEW IF EXISTS {VECTORS_VIEW}",
        f"CREATE VIEW {VECTORS_VIEW} WITH (security_barrier) AS "
        "SELECT id, record_id, embedding FROM data.chunks",
        f"GRANT SELECT ON {VECTORS_VIEW} TO {reader}",
        f"GRANT CREATE ON SCHEMA data TO {owner}",
        f"ALTER VIEW {VECTORS_VIEW} OWNER TO {owner}",
        f"REVOKE CREATE ON SCHEMA data FROM {owner}",
    ):
        conn.execute(text(statement))
    return ["view"]


def _missing_lend(conn: Connection) -> str | None:
    """The grant the migration login needs to hand the view to its owner, where it lacks it;
    None where it holds that role with SET, as the store's migration lends it. A copy of the
    database whose store was taken down takes the lend back from every copy: roles are the
    server's."""
    owner = view_owner_role()
    lent = _row(
        conn,
        _Held,
        "SELECT pg_has_role(current_user, CAST(:r AS name), 'SET') AS held",
        {"r": owner},
    )
    if lent is not None and lent.held:
        return None
    me = _row(conn, _Name, "SELECT CAST(current_user AS text) AS name", {})
    login = me.name if me else "the migration login"
    return f"GRANT {owner} TO {login} WITH INHERIT FALSE, SET TRUE"


def _make_function(conn: Connection, schema: str, found: str | None) -> list[str]:
    if found == _expected_function(schema):
        return []
    for statement in (
        f"DROP FUNCTION IF EXISTS {VECTOR_SEARCH}",
        _CREATE_FUNCTION.format(body=_function(schema)),
        f"REVOKE ALL ON FUNCTION {VECTOR_SEARCH} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {VECTOR_SEARCH} TO {reader_role()}",
    ):
        conn.execute(text(statement))
    return ["function"]


def install_optional(conn: Connection) -> bool:
    """Add the search by meaning where pgvector is installed and the search by words is
    migrated, inside the caller's transaction, as the migration login. Says whether the
    database has it.

    It changes only what differs from what it would make: a second run, or two at once, change
    nothing, and the table is never rewritten. The extension's schema is looked up and named
    in every reference, never taken from a search path. It never installs the extension. A
    lock it waits for longer than ``LOCK_WAIT`` raises ``SearchSetupError``; the caller's
    transaction then rolls back, so nothing is half made. A migration login that may not hand
    the view to its owner changes nothing and logs, on one line, the grant to run: the upgrade
    goes on, and a database without the view searches by words alone until it is run."""
    try:
        before = _bound_lock_wait(conn)
        conn.execute(text(_STEP_LOCK))
        state = _row(conn, _ArmState, _STATE, {})
        if state is None or state.schema_name is None or not state.searched:
            why = (
                "the data store's search is not migrated here"
                if state is not None and state.schema_name is not None
                else "pgvector is not installed here"
            )
            log.info("search_by_meaning_unavailable", why=why)
            return False
        schema = state.schema_name
        if state.view_state != _expected_view() and (grant := _missing_lend(conn)):
            owner = view_owner_role()
            log.warning(
                "search_by_meaning_unavailable",
                why=f"the migration login may not hand the search by meaning's view to {owner}, "
                "so the step changed nothing",
                hint=f"as a superuser or an admin of {owner}, run {grant}; then migrate again",
            )
            return False
        made = [
            *_grant_usage(conn, schema),
            *_add_column(conn, schema, state.column_type),
            *_make_view(conn, state.view_state),
            *_make_function(conn, schema, state.function_state),
        ]
        conn.execute(text("SELECT set_config('lock_timeout', :v, true)"), {"v": before})
        log.info("search_by_meaning_ready", made=made, schema=schema)
        return True
    except DBAPIError as exc:
        if sql_state(exc) != "55P03":
            raise
        raise SearchSetupError(
            "lock_timeout",
            "The search by meaning was not added: another session held an object it changes "
            "for longer than the migrate step waits. Nothing was changed; migrate again.",
        ) from exc


@contextmanager
def _transaction(conn: Connection) -> Generator[None]:
    """A transaction of the step's own, or a savepoint inside the caller's."""
    if conn.in_transaction():
        with conn.begin_nested():
            yield
    else:
        with conn.begin():
            yield


def migrate_step(conn: Connection, options: Mapping[str, str]) -> None:
    """Alembic's environment runs this after the migrations on every online run (the
    ``daimon.migrate_steps`` entry point), with its ``-x`` options: ``install_optional`` in
    one transaction, under the role prefix the migrations used."""
    with role_prefix(options.get("role_prefix", "")), _transaction(conn):
        install_optional(conn)
