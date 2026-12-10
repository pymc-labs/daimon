"""directory_fence: the directory holds main's facts as they stand, and a read checks them.

The directory has no time of its own. `read_at` and `valid_until` go from `dir_workspaces`,
`dir_rooms` and `dir_people`, and `valid_until` from `data.read_contexts`. They come from 0254,
which ships only with this migration: if 0254 ever ships alone, the drop moves to a later one.
A directory counts only while it was written for main's current mark: `dir_workspaces` records
the mark of main's set it was written from (`main_generation`, `main_changes`) and main's
withdrawal count (`main_withdrawals`).

`discord_audience_state.withdrawals` counts main's withdrawals: a `BEFORE UPDATE` trigger adds
one whenever an update sets `complete` false and moves the generation, and only the trigger
moves it. The store's login reads it at the end of `data.ws_discord_audience_state`, which the
definer group may now read too.

A read context names the mark and withdrawal count of main's set it was opened under (the
same three columns). `data.ctx_row()`, which every reader relation and function reaches,
refuses a context whose mark is no longer main's complete set (`DA003`), and a context naming
a Discord source, or a room, without a mark (`DA001`, as a stale one).
`data.ctx_main_fresh_until()` gives main's `fresh_until` under the same checks, so the reader
can judge main's freshness again before it releases what it read. Main's freshness is judged
by the reader with main's own helper; the SQL checks the mark, the count and completeness
only.

Twelve statement triggers with transition tables replace `0254`'s row triggers: a statement
moves each workspace's directory generation once, and an UPDATE moves it only when a row's
facts under its key changed (a room's new name moves nothing).

It is a contract change: the previous release writes and reads the dropped columns. The
downgrade puts back the columns (every answer expired, so nothing reads until published
again), the row triggers, the view and `ctx_row` as the earlier migrations made them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

from alembic import context, op

revision: str = "0267_directory_fence"
down_revision: str | None = "0266_fair_order"
branch_labels: str | None = None
depends_on: str | None = None

#: The views of main's tables this migration changes, with the columns each shows after it.
MAIN_VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    "data.ws_discord_audience_state": (
        "tenant_id",
        "complete",
        "generation",
        "fresh_until",
        "changes",
        "withdrawals",
    ),
}

#: The withdrawal count's trigger, as `daimon.core._models.WITHDRAWAL_COUNT` installs it.
WITHDRAWAL_COUNT: tuple[str, ...] = (
    """CREATE OR REPLACE FUNCTION discord_audience_count_withdrawals() RETURNS trigger
  LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  NEW.withdrawals := OLD.withdrawals
    + CASE WHEN NOT NEW.complete AND NEW.generation IS DISTINCT FROM OLD.generation
           THEN 1 ELSE 0 END;
  RETURN NEW;
END $$""",
    """CREATE OR REPLACE TRIGGER discord_audience_state_withdrawals
  BEFORE UPDATE ON discord_audience_state FOR EACH ROW
  EXECUTE FUNCTION discord_audience_count_withdrawals()""",
)

#: The directory's tables whose rows move the generation, each with the columns of a row's
#: facts under its key: an UPDATE that leaves them as they were moves nothing.
_FACTS: dict[str, str] = {
    "dir_rooms": "room_key, kind",
    "dir_room_readers": "room_key, identity_key, origin, via, history_from",
    "dir_room_unlisted": "room_key, population",
    "dir_people": "identity_key, origin",
}

#: The columns that go, and come back on the downgrade.
_TIMES = (
    "ALTER TABLE public.dir_workspaces DROP COLUMN read_at, DROP COLUMN valid_until",
    "ALTER TABLE public.dir_rooms DROP COLUMN read_at, DROP COLUMN valid_until",
    "ALTER TABLE public.dir_people DROP COLUMN read_at, DROP COLUMN valid_until",
)
_MARKS = (
    "ALTER TABLE public.dir_workspaces ADD COLUMN main_generation bigint, "
    "ADD COLUMN main_changes bigint, ADD COLUMN main_withdrawals bigint",
    "ALTER TABLE data.read_contexts DROP COLUMN valid_until, ADD COLUMN main_generation bigint, "
    "ADD COLUMN main_changes bigint, ADD COLUMN main_withdrawals bigint",
)
# Every answer the downgrade puts back has expired: nothing reads it until it is published
# again by the previous release.
_TIMES_BACK = (
    "ALTER TABLE data.read_contexts DROP COLUMN main_generation, DROP COLUMN main_changes, "
    "DROP COLUMN main_withdrawals, ADD COLUMN valid_until timestamptz",
    "ALTER TABLE public.dir_workspaces DROP COLUMN main_generation, DROP COLUMN main_changes, "
    "DROP COLUMN main_withdrawals",
    *(
        f"ALTER TABLE public.{table} ADD COLUMN read_at timestamptz NOT NULL DEFAULT '-infinity', "
        "ADD COLUMN valid_until timestamptz NOT NULL DEFAULT '-infinity'"
        for table in ("dir_workspaces", "dir_rooms", "dir_people")
    ),
    *(
        f"ALTER TABLE public.{table} ALTER COLUMN read_at DROP DEFAULT, "
        "ALTER COLUMN valid_until DROP DEFAULT"
        for table in ("dir_workspaces", "dir_rooms", "dir_people")
    ),
)

_WITH_WITHDRAWALS = """CREATE OR REPLACE VIEW data.ws_discord_audience_state
  WITH (security_barrier) AS
  SELECT tenant_id, complete, generation, fresh_until, changes, withdrawals
    FROM public.discord_audience_state
   WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"""

#: Every reader relation and function reaches this check first.
_CTX_ROW = """CREATE FUNCTION data.ctx_row() RETURNS data.read_contexts LANGUAGE plpgsql STABLE
  SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts; e bigint; g bigint; m record;
BEGIN
  SELECT * INTO c FROM data.read_contexts
   WHERE pid = pg_backend_pid() AND xact = pg_current_xact_id_if_assigned();
  IF NOT FOUND THEN RETURN NULL; END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'read path needs read committed' USING ERRCODE = 'DA002';
  END IF;
  SELECT coalesce((SELECT content_epoch FROM data.workspace_content_epochs
                    WHERE tenant_id = c.tenant_id), 1) INTO e;
  IF e IS DISTINCT FROM c.content_epoch THEN
    RAISE EXCEPTION 'stale read context' USING ERRCODE = 'DA001';
  END IF;
  IF c.directory_generation IS NOT NULL THEN
    SELECT coalesce((SELECT generation FROM public.dir_generations
                      WHERE tenant_id = c.tenant_id), 1) INTO g;
    IF g IS DISTINCT FROM c.directory_generation THEN
      RAISE EXCEPTION 'stale read context' USING ERRCODE = 'DA001';
    END IF;
  END IF;
  -- A Discord source, or a room, is read only under the mark of main's complete set the
  -- context was opened under, with main's withdrawal count then.
  IF c.main_generation IS NULL THEN
    IF cardinality(c.rooms) > 0 OR EXISTS (SELECT 1 FROM data.sources s
                                            WHERE s.id = ANY (c.acl_sources)
                                              AND s.kind = 'discord') THEN
      RAISE EXCEPTION 'read context without main''s mark' USING ERRCODE = 'DA001';
    END IF;
  ELSE
    SELECT s.complete, s.generation, s.changes, s.withdrawals INTO m
      FROM data.ws_discord_audience_state s WHERE s.tenant_id = c.tenant_id;
    IF NOT FOUND OR NOT m.complete
       OR (m.generation, m.changes, m.withdrawals)
          IS DISTINCT FROM (c.main_generation, c.main_changes, c.main_withdrawals) THEN
      RAISE EXCEPTION 'main''s room facts moved' USING ERRCODE = 'DA003';
    END IF;
  END IF;
  RETURN c;
END $$"""

#: Main's `fresh_until` for the context's mark, after the context's checks: `bound` is false
#: for a context with no mark, or none.
_MAIN_FRESH = """CREATE FUNCTION data.ctx_main_fresh_until(OUT bound boolean,
    OUT fresh_until timestamptz) LANGUAGE plpgsql STABLE SECURITY DEFINER
  SET search_path = pg_catalog, pg_temp AS $$
DECLARE c data.read_contexts := data.ctx_row();
BEGIN
  bound := c.main_generation IS NOT NULL;
  IF bound THEN
    SELECT s.fresh_until INTO fresh_until FROM data.ws_discord_audience_state s
     WHERE s.tenant_id = c.tenant_id;
  END IF;
END $$"""

_CTX_ROW_FN = "data.ctx_row()"
_MAIN_FRESH_FN = "data.ctx_main_fresh_until()"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _bump(app: str) -> str:
    """One move per workspace a statement changed, made only for a member of the app's group
    (`0254`'s rule: never the tables' owner, never a cascade from deleting a workspace)."""
    return f"""CREATE OR REPLACE FUNCTION public.dir_bump_generation() RETURNS trigger
  LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT coalesce((SELECT pg_has_role('{app}', 'USAGE')
                          AND NOT pg_has_role(c.relowner, 'MEMBER')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'public' AND c.relname = 'dir_generations'),
                  false) THEN
    RETURN NULL;
  END IF;
  IF TG_OP = 'INSERT' THEN
    INSERT INTO public.dir_generations AS g (tenant_id, generation)
    SELECT DISTINCT tenant_id, 2 FROM added
    ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1;
  ELSIF TG_OP = 'DELETE' THEN
    INSERT INTO public.dir_generations AS g (tenant_id, generation)
    SELECT DISTINCT tenant_id, 2 FROM removed
    ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1;
  ELSE
    EXECUTE format('INSERT INTO public.dir_generations AS g (tenant_id, generation) '
      'SELECT DISTINCT d.tenant_id, 2 FROM ('
      '(SELECT tenant_id, %1$s FROM old_rows EXCEPT SELECT tenant_id, %1$s FROM new_rows) UNION '
      '(SELECT tenant_id, %1$s FROM new_rows EXCEPT SELECT tenant_id, %1$s FROM old_rows)) d '
      'WHERE d.tenant_id IN (SELECT tenant_id FROM new_rows) '
      'ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1', TG_ARGV[0]);
  END IF;
  RETURN NULL;
END $$"""


def _row_bump(app: str) -> str:
    """`0254`'s row function, for the downgrade."""
    return f"""CREATE OR REPLACE FUNCTION public.dir_bump_generation() RETURNS trigger
  LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE t uuid;
BEGIN
  IF NOT coalesce((SELECT pg_has_role('{app}', 'USAGE')
                          AND NOT pg_has_role(c.relowner, 'MEMBER')
                     FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
                    WHERE s.nspname = 'public' AND c.relname = 'dir_generations'),
                  false) THEN
    RETURN NULL;
  END IF;
  IF TG_OP = 'DELETE' THEN t := OLD.tenant_id; ELSE t := NEW.tenant_id; END IF;
  INSERT INTO public.dir_generations AS g (tenant_id, generation) VALUES (t, 2)
  ON CONFLICT (tenant_id) DO UPDATE SET generation = g.generation + 1;
  RETURN NULL;
END $$"""


def _statement_triggers() -> list[str]:
    made: list[str] = []
    for table, facts in _FACTS.items():
        made += [
            f"CREATE TRIGGER {table}_added AFTER INSERT ON public.{table} "
            "REFERENCING NEW TABLE AS added FOR EACH STATEMENT "
            "EXECUTE FUNCTION public.dir_bump_generation()",
            f"CREATE TRIGGER {table}_removed AFTER DELETE ON public.{table} "
            "REFERENCING OLD TABLE AS removed FOR EACH STATEMENT "
            "EXECUTE FUNCTION public.dir_bump_generation()",
            f"CREATE TRIGGER {table}_changed AFTER UPDATE ON public.{table} "
            "REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT "
            f"EXECUTE FUNCTION public.dir_bump_generation('{facts}')",
        ]
    return made


#: `0254`'s row triggers, by name and table.
_ROW_TRIGGERS = (
    ("dir_rooms_generation", "dir_rooms"),
    ("dir_rooms_changed", "dir_rooms"),
    ("dir_room_readers_generation", "dir_room_readers"),
    ("dir_room_unlisted_generation", "dir_room_unlisted"),
    ("dir_people_generation", "dir_people"),
    ("dir_people_changed", "dir_people"),
)


def _earlier(name: str, attribute: str) -> object:
    """An attribute of a migration of main's before this one: what the downgrade puts back as
    that migration made it."""
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    assert spec is not None and spec.loader is not None, name
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, attribute)


def _sql(name: str, attribute: str, index: int | None = None) -> str:
    found = _earlier(name, attribute)
    if index is not None and isinstance(found, tuple):
        found = found[index]
    if not isinstance(found, str):
        raise TypeError(f"{name}.{attribute} is not SQL")
    return found


def _make(signature: str, sql: str, callers: str | None, definer: str) -> None:
    """A function made (again: the login cannot replace one the definer owns, but may drop it
    from the schema it owns) and handed to the definer, its callers set while the login owns
    it (`0266_fair_order._make`)."""
    op.execute(f"DROP FUNCTION IF EXISTS {signature}")
    op.execute(sql)
    op.execute(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
    if callers is not None:
        op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO {callers}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {signature} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    app, read, definer = f"{p}daimon_app", f"{p}daimon_data_read", f"{p}daimon_data_definer"
    for name, table in _ROW_TRIGGERS:
        op.execute(f"DROP TRIGGER {name} ON public.{table}")
    op.execute(_bump(app))
    for statement in _statement_triggers():
        op.execute(statement)
    for statement in (*_TIMES, *_MARKS):
        op.execute(statement)
    op.execute(
        "ALTER TABLE discord_audience_state ADD COLUMN withdrawals bigint NOT NULL DEFAULT 0"
    )
    for statement in WITHDRAWAL_COUNT:
        op.execute(statement)
    op.execute("REVOKE ALL ON FUNCTION discord_audience_count_withdrawals() FROM PUBLIC")
    op.execute(_WITH_WITHDRAWALS)
    op.execute(f"GRANT SELECT ON data.ws_discord_audience_state TO {definer}")
    _make(_CTX_ROW_FN, _CTX_ROW, None, definer)
    _make(_MAIN_FRESH_FN, _MAIN_FRESH, read, definer)


def downgrade() -> None:
    """The earlier functions, view, columns and row triggers back; the directory's answers
    come back expired, and the withdrawal count goes."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    app, definer = f"{p}daimon_app", f"{p}daimon_data_definer"
    op.execute(f"DROP FUNCTION {_MAIN_FRESH_FN}")
    op.execute(f"DROP FUNCTION {_CTX_ROW_FN}")
    for statement in _TIMES_BACK:
        op.execute(statement)
    _make(_CTX_ROW_FN, _sql("0253_data_store", "_CONTEXT", 0), None, definer)
    op.execute("DROP VIEW data.ws_discord_audience_state")
    op.execute(_sql("0260_discord_audience_changes", "_WITH_CHANGES"))
    op.execute(f"GRANT SELECT ON data.ws_discord_audience_state TO {app}")
    op.execute("DROP TRIGGER discord_audience_state_withdrawals ON discord_audience_state")
    op.execute("DROP FUNCTION discord_audience_count_withdrawals()")
    op.execute("ALTER TABLE discord_audience_state DROP COLUMN withdrawals")
    for table in _FACTS:
        for event in ("added", "removed", "changed"):
            op.execute(f"DROP TRIGGER {table}_{event} ON public.{table}")
    op.execute(_row_bump(app))
    triggers = _earlier("0254_data_source_and_directory", "_TRIGGERS")
    assert isinstance(triggers, tuple)
    for statement in triggers[: len(_ROW_TRIGGERS)]:
        assert isinstance(statement, str)
        op.execute(statement)
