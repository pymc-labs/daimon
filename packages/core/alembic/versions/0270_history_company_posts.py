"""The history store's copy of the company page's public posts, found from every place.

The `history_sync` worker copies the public posts of the workspace's one company page: each
post's text, its article title when it shares one, and when it was published. A post is an
`items` row of origin `posts` under the one unit `posts:company`, with one part that holds
its text directly (written whole, never rebuilt from other rows), embedded by the same
meaning path and found by the same search and release as a meeting part. No comment, no
reaction and no person but the page is copied.

- Writes, as `sync_writer`, behind the store's guard: `put_post` (whole, forward by its
  stamp; an edit replaces the text and empties its vector; an unchanged copy writes
  nothing), `drop_post`, `put_posts_listed` and `sweep_posts` (what a whole listing of the
  page did not show is removed), and `posts_kept`. `drop_unit` also removes the posts copy.
- Reads: `_arm`, `status` and `release` take the posts unit among the units of
  `p_meetings` (the copies of documents a place reaches: recorder collections, and the
  posts every place reaches); the reading side passes it for every decided place. A part
  of origin `posts` is searched, released and counted as a meeting part is. `status` says
  `sign_in` when the page's sign-in needs connecting again and `two_pages` when the
  workspace holds keys for two company pages, so nothing is copied.

The three functions are replaced in place, as the owner: each body is the meetings
migration's with the changes listed in `_CHANGES`, so the release before this one, which
never passes the posts unit, reads as it did. The downgrade drops the posts copy and puts
those bodies back.

Revision ID: 0270_history_company_posts
Revises: 0269_space_pin_follows_rename

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import logging
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0270_history_company_posts"
down_revision: str | None = "0269_space_pin_follows_rename"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` is filled in with plain `str.replace`.
_FUNCTIONS = (
    # One public post of the page, whole: when it was published, its article's title (or
    # none) and its text, in the unit `p_unit` (`posts:<page>`). Forward only by `p_stamp`.
    # Unchanged, it writes nothing; changed, its one part takes the new text at once, with
    # no vector until the meaning pass computes one. Whether anything was written.
    """
    CREATE FUNCTION {schema}.put_post(p_tenant uuid, p_unit text, p_id text, p_at timestamptz,
                                      p_title text, p_text text, p_stamp bigint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_title text := coalesce(p_title, '');
      v_text text := coalesce(p_text, '');
      v_old {schema}.items;
      v_was text;
      v_item uuid;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'posts');
      IF coalesce(p_id, '') = '' OR coalesce(p_unit, '') NOT LIKE 'posts:_%' OR p_at IS NULL
         OR p_stamp IS NULL THEN
        RAISE EXCEPTION 'put_post: a post, its copy, a time and a stamp are required';
      END IF;
      SELECT * INTO v_old FROM {schema}.items
       WHERE tenant_id = p_tenant AND origin = 'posts' AND ext_id = p_id FOR UPDATE;
      IF FOUND THEN
        IF p_stamp <= v_old.stamp THEN
          RETURN false;
        END IF;
        v_item := v_old.id;
        SELECT p.text INTO v_was FROM {schema}.parts p
         WHERE p.tenant_id = p_tenant AND p.id = md5(v_item::text || ':' || '0')::uuid;
        IF v_old.unit = p_unit AND v_old.at = p_at AND v_old.title = v_title
           AND v_old.state = 'shown' AND v_was IS NOT DISTINCT FROM v_text THEN
          RETURN false;
        END IF;
        UPDATE {schema}.items
           SET unit = p_unit, read_key = p_unit, at = p_at, title = v_title, state = 'shown',
               stamp = p_stamp
         WHERE tenant_id = p_tenant AND id = v_item;
      ELSE
        v_item := gen_random_uuid();
        INSERT INTO {schema}.items (tenant_id, id, origin, ext_id, unit, read_key, at, title,
                                    stamp)
        VALUES (p_tenant, v_item, 'posts', p_id, p_unit, p_unit, p_at, v_title, p_stamp);
      END IF;
      INSERT INTO {schema}.parts AS t (tenant_id, id, origin, unit, read_key, item_id, ord, at,
                                       title, text, version, need)
      VALUES (p_tenant, md5(v_item::text || ':' || '0')::uuid, 'posts', p_unit, p_unit, v_item, 0,
              p_at, v_title, v_text, p_stamp, p_stamp)
      ON CONFLICT (tenant_id, id) DO UPDATE
         SET unit = excluded.unit, read_key = excluded.read_key, at = excluded.at,
             title = excluded.title, text = excluded.text, embedding = NULL,
             version = excluded.version, need = excluded.need, hidden = false;
      RETURN true;
    END $$
    """,
    # A post deleted at the page, or no longer public: removed whole. Whether it was stored.
    """
    CREATE FUNCTION {schema}.drop_post(p_tenant uuid, p_id text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'posts');
      RETURN {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'posts' AND i.ext_id = p_id)) > 0;
    END $$
    """,
    # How many posts the unit's copy holds.
    """
    CREATE FUNCTION {schema}.posts_kept(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'posts');
      RETURN (SELECT count(*) FROM {schema}.items i
               WHERE i.tenant_id = p_tenant AND i.origin = 'posts' AND i.unit = p_unit);
    END $$
    """,
    # Public posts a whole listing under way showed, kept across passes; `p_fresh` on its
    # first page forgets what an earlier listing that never ended showed.
    """
    CREATE FUNCTION {schema}.put_posts_listed(p_tenant uuid, p_unit text, p_ids text[],
                                              p_fresh boolean)
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'posts');
      INSERT INTO {schema}.passes (tenant_id, origin, unit) VALUES (p_tenant, 'posts', p_unit)
      ON CONFLICT DO NOTHING;
      IF p_fresh THEN
        DELETE FROM {schema}.listing_seen
         WHERE tenant_id = p_tenant AND origin = 'posts' AND unit = p_unit;
      END IF;
      INSERT INTO {schema}.listing_seen (tenant_id, origin, unit, ext_id)
      SELECT p_tenant, 'posts', p_unit, x FROM unnest(coalesce(p_ids, '{}')) x
      ON CONFLICT DO NOTHING;
    END $$
    """,
    # The whole listing ended: the stored posts of the unit it did not show are removed; how
    # many. The next listing starts with nothing seen.
    """
    CREATE FUNCTION {schema}.sweep_posts(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'posts');
      v_count := {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'posts' AND i.unit = p_unit
           AND NOT EXISTS (SELECT 1 FROM {schema}.listing_seen s
                            WHERE s.tenant_id = p_tenant AND s.origin = 'posts'
                              AND s.unit = p_unit AND s.ext_id = i.ext_id)));
      DELETE FROM {schema}.listing_seen
       WHERE tenant_id = p_tenant AND origin = 'posts' AND unit = p_unit;
      RETURN v_count;
    END $$
    """,
)

_CHANGES: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    (
        "{schema}._arm(",
        "p_meetings text[])",
        (
            (
                "OR (p.origin = 'meetings' AND $6 IS NULL AND $7 IS NULL",
                "OR (p.origin IN ('meetings', 'posts') AND $6 IS NULL AND $7 IS NULL",
            ),
        ),
    ),
    (
        "{schema}.status(",
        "p_meetings text[])",
        (
            (
                "WHEN r.unit LIKE 'meetings:%' AND u.note = 'sign_in' THEN 'sign_in'",
                "WHEN r.unit LIKE 'meetings:%' AND u.note = 'sign_in' THEN 'sign_in'\n"
                "                    WHEN r.unit LIKE 'posts:%'"
                " AND u.note IN ('sign_in', 'two_pages') THEN u.note",
            ),
        ),
    ),
    (
        "{schema}.release(",
        "p_meetings text[])",
        (
            (
                "OR (p.origin = 'meetings' AND p.read_key = ANY (coalesce(p_meetings, '{}'))))",
                "OR (p.origin IN ('meetings', 'posts')\n"
                "                    AND p.read_key = ANY (coalesce(p_meetings, '{}'))))",
            ),
            (
                "SELECT ok.ord, ok.pid, i.ext_id, ok.unit, ok.at, ok.title, ok.text, ok.tsv\n",
                "SELECT ok.ord, ok.pid, i.ext_id, ok.unit, ok.at, ok.title, ok.text, ok.tsv,\n"
                "               ok.origin\n",
            ),
            (
                "WHERE ok.origin = 'meetings' AND p_ids IS NULL",
                "WHERE ok.origin IN ('meetings', 'posts') AND p_ids IS NULL",
            ),
            ("'meetings', meet.title", "meet.origin, meet.title"),
        ),
    ),
)
"""Each read replaced in place, found among the meetings migration's functions by its head
and the end of its arguments, with each change made to that body: (as it was, as it is).
A post part goes where a meeting part goes, under the units of `p_meetings`, and says its
own origin."""

_WRITES = (
    "{schema}.put_post(uuid,text,text,timestamptz,text,text,bigint)",
    "{schema}.drop_post(uuid,text)",
    "{schema}.posts_kept(uuid,text)",
    "{schema}.put_posts_listed(uuid,text,text[],boolean)",
    "{schema}.sweep_posts(uuid,text)",
)

_CALLERS = tuple((routine, "sync_writer") for routine in _WRITES)

_DROPS = tuple(f"FUNCTION {routine}" for routine in reversed(_WRITES))


def _meetings() -> ModuleType:
    """The meetings migration, whose reads this one changes and puts back."""
    (path,) = Path(__file__).parent.glob("*_history_meetings.py")
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _bodies(*, changed: bool, schema: str) -> list[str]:
    """The three reads as the meetings migration made them, or with `_CHANGES` made; each to
    replace the function in place."""
    meetings = _meetings()
    out: list[str] = []
    for head, ends, changes in _CHANGES:
        (body,) = (
            sql
            for sql in meetings._FUNCTIONS  # pyright: ignore[reportPrivateUsage]
            if f"FUNCTION {head}" in sql and ends in sql.split("RETURNS", 1)[0]
        )
        for was, now in changes if changed else ():
            assert body.count(was) == 1, f"{head}: {was!r} is not in the body once"
            body = body.replace(was, now)
        filled = meetings._filled(body, schema)  # pyright: ignore[reportPrivateUsage]
        out.append(filled.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1))
    return out


def statements(schema: str = SCHEMA) -> list[str]:
    """Every statement that adds the posts copy's writes to the store in `schema`, in order;
    the changed reads are apart (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [sql.replace("{schema}", schema) for sql in (*_FUNCTIONS, *callers)]


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the new functions to the store's roles that exist; logs what is missing."""
    missing: list[str] = list(
        op.get_bind()
        .execute(
            sa.text(f"SELECT {schema}.settle(:definer, :sync_writer, :reader, :replayer)"),
            roles._asdict(),
        )
        .scalar_one()
    )
    for line in missing:
        _log.warning("history store: %s; run SELECT %s.settle(); once it is ready", line, schema)
    return missing


def as_table_owner(schema: str, *sqls: str) -> None:
    """Run `sqls` as the owner of the store's tables, as replacing or dropping what was
    settled onto the owner role needs (the restricted migrating login holds it with SET,
    not INHERIT); its own role is set back after."""
    owner, me, role = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT pg_get_userbyid(c.relowner), current_user, current_setting('role')"
                " FROM pg_class c WHERE c.oid = CAST(:t AS regclass)"
            ),
            {"t": f"{schema}.parts"},
        )
        .one()
    )
    if owner == me:
        for sql in sqls:
            op.execute(sql)
        return
    op.execute(f"SET LOCAL ROLE {_quoted(owner)}")
    for sql in sqls:
        op.execute(sql)
    op.execute("SET LOCAL ROLE NONE" if role == "none" else f"SET LOCAL ROLE {_quoted(role)}")


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Add the posts writes, make the three reads take posts, then settle the store."""
    for sql in statements(schema):
        op.execute(sql)
    as_table_owner(schema, *_bodies(changed=True, schema=schema))
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop the posts copy and its writes; put the three reads back."""
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    # Every workspace's rows: the owner reads its forced tables only with row security
    # lifted, for this transaction's deletes alone.
    forced = ("items", "passes")
    as_table_owner(
        schema,
        *(f"ALTER TABLE {schema}.{t} NO FORCE ROW LEVEL SECURITY" for t in forced),
        f"DELETE FROM {schema}.parts WHERE origin = 'posts'",
        f"DELETE FROM {schema}.items WHERE origin = 'posts'",
        f"DELETE FROM {schema}.listing_seen WHERE origin = 'posts'",
        f"DELETE FROM {schema}.passes WHERE origin = 'posts'",
        *(f"ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY" for t in forced),
        *_bodies(changed=False, schema=schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )
    settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
