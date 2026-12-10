"""The deploy's migrate step: what of the search by meaning pgvector decides.

Alembic's environment runs ``migrate_step`` (the ``daimon.migrate_steps`` entry point) after
every online run, as the migration login, so a migration head plus the installed extensions
decide the schema. Every search reads through the one protected relation
(``data.chunk_search_v``, migration ``data_search_barrier``), which holds no vector yet. Where
pgvector is installed and that relation is migrated, ``install_optional`` keeps the
embeddings' column, makes ``data.search_vectors``, which the previous release calls, answer
nothing, and takes the read role's grant on that release's view of the embeddings away; where
the vectors' table is migrated too (``data_embeddings``), it gives that table its column
(``install_vector_column``). Elsewhere it changes nothing. The server searches by words alone.
"""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from datetime import timedelta
from typing import Literal

from daimon.core.data_store.failures import sql_state
from daimon.core.data_store.roles import reader_role, role_prefix, view_owner_role, writer_role
from daimon.core.errors import DaimonError
from daimon.data.embed import EMBEDDING_WIDTH
from daimon.data.store.search import VECTOR_SEARCH, VECTORS_VIEW
from pydantic import BaseModel, ConfigDict, model_validator
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from structlog.stdlib import BoundLogger, get_logger

log: BoundLogger = get_logger(__name__)

DIMENSIONS = EMBEDDING_WIDTH
"""The width of the embedding column the migrate step adds."""
VECTORS_TABLE = "data.chunk_embeddings"
"""The vectors' table (migration ``data_embeddings``), one row per chunk and specification."""

#: How long the step waits for a lock before it gives up and changes nothing: the same as
#: every migration, or the session's own setting where that is shorter.
LOCK_WAIT = timedelta(seconds=5)
#: One step at a time: a second migrate run waits for the first, within ``LOCK_WAIT``.
_STEP_LOCK = "SELECT pg_advisory_xact_lock(hashtext('daimon.data.search_by_meaning'))"

type SetupProblem = Literal["lock_timeout", "unexpected_column", "schema_usage", "view_owner"]


class SearchSetupError(DaimonError, RuntimeError):
    """The migrate step could not finish, and changed nothing; the message says why and what to
    run."""

    def __init__(self, code: SetupProblem, detail: str) -> None:
        super().__init__(detail)
        self.code: SetupProblem = code


#: The search by meaning as the previous release calls it, answering nothing: no search
#: compares a vector outside the one protected relation (`data.chunk_search_v`), and the
#: previous release reads no vector and searches by words alone.
_NOTHING = """
  SELECT CAST(NULL AS uuid), CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS real)
   WHERE false
"""
_WHY_NOTHING = (
    "Answers nothing: a search reads only data.chunk_search_v, so the release that calls this "
    "searches by words alone. jit = off, as on every search."
)
_CREATE_FUNCTION = (
    "CREATE FUNCTION data.search_vectors(q text, lim integer) "
    "RETURNS TABLE (record_id uuid, title text, chunk_text text, score real) "
    "LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET jit = off AS $search$"
    f"{_NOTHING}$search$"
)
#: Each grant on an object, but its owner's, as `role=PRIVILEGE`, in order.
_GRANTS = (
    "coalesce((SELECT array_agg(g.who || '=' || g.privilege_type ORDER BY g.who, "
    "g.privilege_type) FROM (SELECT CASE WHEN x.grantee = 0 THEN 'PUBLIC' "
    "ELSE pg_get_userbyid(x.grantee) END AS who, x.privilege_type "
    "FROM aclexplode(coalesce({acl}, acldefault('{kind}', {owner}))) x "
    "WHERE x.grantee <> {owner}) g), '{{}}')"
)
#: The search by meaning as the step compares it with its own; no row where it is absent.
_FUNCTION_STATE = f"""SELECT p.prosecdef AS definer, p.provolatile::text AS volatility,
  l.lanname::text AS language, pg_get_function_result(p.oid) AS result,
  coalesce(p.proconfig, '{{}}') AS config,
  {_GRANTS.format(acl="p.proacl", kind="f", owner="p.proowner")} AS grants,
  p.prosrc AS source
  FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
 WHERE p.oid = to_regprocedure('{VECTOR_SEARCH}')"""


class _FunctionState(BaseModel):
    """Whether the function runs as its owner, its volatility (``s``: stable), its language,
    what it returns, its settings, its grants, and its body as written, which must match the
    step's own exactly."""

    model_config = ConfigDict(frozen=True)

    definer: bool
    volatility: str
    language: str
    result: str
    config: tuple[str, ...]
    grants: tuple[str, ...]
    source: str


#: A column's type as ``schema.type``, with ``(width)`` where it has one; null where the table
#: or the column is absent.
_TYPE_OF = """(SELECT format('%I.%I', n.nspname, t.typname)
     || CASE WHEN a.atttypmod >= 0 THEN format('(%s)', a.atttypmod) ELSE '' END
     FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
     JOIN pg_namespace n ON n.oid = t.typnamespace
    WHERE a.attrelid = to_regclass('{table}') AND a.attname = '{column}'
      AND NOT a.attisdropped)"""
#: What the step finds, in one read: the extension's schema, whether the protected relation is
#: migrated, the embeddings' column's type, whether the vectors' table is migrated and its
#: column's type, whether the read role may still read the previous release's view of the
#: embeddings, and the search by meaning's columns under a ``function_`` prefix (null where it
#: is absent).
_STATE = f"""SELECT
  (SELECT quote_ident(n.nspname) FROM pg_extension e
     JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector') AS schema_name,
  to_regclass('data.chunk_search_v') IS NOT NULL AS protected,
  {_TYPE_OF.format(table="data.chunks", column="embedding")} AS column_type,
  to_regclass('{VECTORS_TABLE}') IS NOT NULL AS vectors_table,
  {_TYPE_OF.format(table=VECTORS_TABLE, column="vec")} AS vector_type,
  coalesce((SELECT has_table_privilege(CAST(:reader AS name), c.oid, 'SELECT') FROM pg_class c
             WHERE c.oid = to_regclass('{VECTORS_VIEW}')), false) AS view_read,
  {", ".join(f"f.{name} AS function_{name}" for name in _FunctionState.model_fields)}
  FROM (SELECT 1) one LEFT JOIN ({_FUNCTION_STATE}) f ON true"""


class _State(BaseModel):
    """What the step finds (``_STATE``), the function gathered from its prefixed columns."""

    model_config = ConfigDict(frozen=True)

    schema_name: str | None
    protected: bool
    column_type: str | None
    vectors_table: bool
    vector_type: str | None
    view_read: bool
    function: _FunctionState | None

    @model_validator(mode="before")
    @classmethod
    def _nest(cls, row: Mapping[str, object]) -> Mapping[str, object]:
        """Gather the prefixed columns of one row into the function."""
        found = dict(row)
        fields = _FunctionState.model_fields
        columns = {name: found.pop(f"function_{name}", None) for name in fields}
        found["function"] = None if all(v is None for v in columns.values()) else columns
        return found


class _Usage(BaseModel):
    model_config = ConfigDict(frozen=True)

    usage: bool


class _Setting(BaseModel):
    model_config = ConfigDict(frozen=True)

    ms: int


class _Held(BaseModel):
    model_config = ConfigDict(frozen=True)

    held: bool | None


def _row[M: BaseModel](
    conn: Connection, model: type[M], sql: str, params: Mapping[str, object]
) -> M | None:
    row = conn.execute(text(sql), dict(params)).first()
    return None if row is None else model.model_validate(row, from_attributes=True)


def _expected_function() -> _FunctionState:
    return _FunctionState(
        definer=False,
        volatility="s",
        language="sql",
        result="TABLE(record_id uuid, title text, chunk_text text, score real)",
        config=("search_path=pg_catalog, pg_temp", "jit=off"),
        grants=(f"{reader_role()}=EXECUTE",),
        source=_NOTHING,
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
            f"data.chunks.embedding is {found}, not {want}: the migrate step changed nothing. "
            "Drop that column, or make it the step's type, and migrate again.",
        )
    # No default: Postgres adds the column without rewriting the table.
    conn.execute(text(f"ALTER TABLE data.chunks ADD COLUMN embedding {want}"))
    return ["column"]


def install_vector_column(
    conn: Connection, schema: str, table: bool, found: str | None
) -> list[str]:
    """Give the vectors' table, where it is migrated (``table``), its column ``vec``: pgvector's
    type with no fixed width, since each specification has its own and the code checks it,
    and never null. ``found`` is the column's type as ``_TYPE_OF`` gives it, or None. The
    column goes with its table, so nothing takes it away."""
    want = f"{schema}.vector"
    if not table or found == want:
        return []
    if found is not None:
        raise SearchSetupError(
            "unexpected_column",
            f"{VECTORS_TABLE}.vec is {found}, not {want}: the migrate step changed nothing. "
            "Drop that column, or make it the step's type, and migrate again.",
        )
    conn.execute(
        text(
            f"ALTER TABLE {VECTORS_TABLE} ADD COLUMN vec {want}, "
            "ADD CONSTRAINT chunk_embeddings_vec CHECK (vec IS NOT NULL)"
        )
    )
    return ["vector column"]


def _grant_usage(conn: Connection, schema: str) -> list[str]:
    """The migration login names the extension's type in the column it adds and the writer
    casts to it, so each needs USAGE on the extension's schema. The step grants it where the
    login may; elsewhere the schema's owner runs the grant the refusal names, before anything
    is made."""
    me = _row(conn, _Name, "SELECT CAST(current_user AS text) AS name", {})
    roles = [r for r in (me.name if me else "", writer_role()) if r]
    lacking = [role for role in roles if not _uses(conn, role, schema)]
    refused = SearchSetupError(
        "schema_usage",
        f"The migration login may not use or grant USAGE on schema {schema}, where pgvector "
        f"lives, so the migrate step changed nothing. As that schema's owner, run "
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


def _close_view(conn: Connection, readable: bool) -> list[str]:
    """Take the read role's grant on the previous release's view of the embeddings away, as
    the view's owner (the store's migration lends that role), where the view still has it.
    The view stays, for its owner, until the release that calls it is gone."""
    if not readable:
        return []
    conn.execute(text(f"SET LOCAL ROLE {view_owner_role()}"))
    conn.execute(text(f"REVOKE SELECT ON {VECTORS_VIEW} FROM {reader_role()}"))
    conn.execute(text("RESET ROLE"))
    return ["view"]


def _missing_lend(conn: Connection) -> str | None:
    """The grant the migration login needs to act as the view's owner, where it lacks it;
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


def _make_function(conn: Connection, found: _FunctionState | None) -> list[str]:
    if found == _expected_function():
        return []
    for statement in (
        f"DROP FUNCTION IF EXISTS {VECTOR_SEARCH}",
        _CREATE_FUNCTION,
        f"COMMENT ON FUNCTION {VECTOR_SEARCH} IS '{_WHY_NOTHING}'",
        f"REVOKE ALL ON FUNCTION {VECTOR_SEARCH} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {VECTOR_SEARCH} TO {reader_role()}",
    ):
        conn.execute(text(statement))
    return ["function"]


def install_optional(conn: Connection) -> list[str]:
    """Where pgvector is installed and the protected relation is migrated, inside the caller's
    transaction, as the migration login: keep the embeddings' column (``embed_pending`` fills
    it), make ``data.search_vectors`` answer nothing, take the read role's grant on
    ``data.chunk_vectors_v`` away and give the vectors' table its column
    (``install_vector_column``). Returns what it changed.

    It changes only what differs from what it would make: a second run, or two at once, change
    nothing, and the table is never rewritten. The extension's schema is looked up and named
    in every reference, never taken from a search path. It never installs the extension. A
    lock it waits for longer than ``LOCK_WAIT`` raises ``SearchSetupError``; the caller's
    transaction then rolls back, so nothing is half made. Where the read role still reads the
    previous release's view and the migration login may not act as that view's owner, it
    raises ``SearchSetupError`` naming the grant to run: the upgrade fails rather than leave
    that view readable."""
    try:
        before = _bound_lock_wait(conn)
        conn.execute(text(_STEP_LOCK))
        found = conn.execute(text(_STATE), {"reader": reader_role()}).mappings().one()
        state = _State.model_validate(found)
        if state.schema_name is None or not state.protected:
            why = (
                "the data store's search is not migrated here"
                if state.schema_name is not None
                else "pgvector is not installed here"
            )
            log.info("search_by_meaning_unavailable", why=why)
            return []
        schema = state.schema_name
        if state.view_read and (grant := _missing_lend(conn)):
            owner = view_owner_role()
            raise SearchSetupError(
                "view_owner",
                f"The migration login may not act as {owner}, which owns {VECTORS_VIEW}, so "
                f"the migrate step could not revoke SELECT on it from {reader_role()} and "
                f"changed nothing. As a superuser or an admin of {owner}, run {grant}; then "
                "migrate again.",
            )
        made = [
            *_grant_usage(conn, schema),
            *_make_function(conn, state.function),
            *_close_view(conn, state.view_read),
            *_add_column(conn, schema, state.column_type),
            *install_vector_column(conn, schema, state.vectors_table, state.vector_type),
        ]
        conn.execute(text("SELECT set_config('lock_timeout', :v, true)"), {"v": before})
        log.info("search_by_meaning_step", made=made, schema=schema)
        return made
    except DBAPIError as exc:
        if sql_state(exc) != "55P03":
            raise
        raise SearchSetupError(
            "lock_timeout",
            "Another session held an object the migrate step changes for longer than the step "
            "waits. Nothing was changed; migrate again.",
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
