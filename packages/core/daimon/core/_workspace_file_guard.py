"""The trigger that lets a saved revision of a workspace's file change in one way only.

A revision is written once. The one change it may take in place is an erasure
(`daimon.core.stores.workspace_file_revisions.erase_account`): exactly one account leaves
every group and `people`, the names `people` held for it leave the file's own group lines,
`redacted_at` is set, and nothing else moves, so its number, parent, readers, digest and
author stay. Anything else is refused, whoever writes.

Plain SQL, so the file's migration carries its own copy (as `CREATE`, not `CREATE OR
REPLACE`, since it only adds); a test keeps the two equal.
"""

from __future__ import annotations

from typing import Final

INSTALL: Final = (
    """CREATE OR REPLACE FUNCTION workspace_file_revisions_erase_only() RETURNS trigger
LANGUAGE plpgsql AS $guard$
DECLARE
    removed text[];
    names text[];
BEGIN
    removed := ARRAY(
        (SELECT p.value #>> '{}' FROM jsonb_each(OLD.people) p
         UNION SELECT a.value #>> '{}'
           FROM jsonb_each(OLD.groups) g, jsonb_array_elements(g.value) a)
        EXCEPT
        (SELECT p.value #>> '{}' FROM jsonb_each(NEW.people) p
         UNION SELECT a.value #>> '{}'
           FROM jsonb_each(NEW.groups) g, jsonb_array_elements(g.value) a));
    names := ARRAY(
        SELECT p.key FROM jsonb_each(OLD.people) p WHERE (p.value #>> '{}') = ANY (removed));
    IF cardinality(removed) = 1
        AND NEW.redacted_at IS NOT NULL
        AND (NEW.tenant_id, NEW.revision, NEW.parent, NEW.readers, NEW.digest, NEW.applied_by,
             NEW.applied_at)
            IS NOT DISTINCT FROM
            (OLD.tenant_id, OLD.revision, OLD.parent, OLD.readers, OLD.digest, OLD.applied_by,
             OLD.applied_at)
        AND NEW.groups = (
            SELECT coalesce(jsonb_object_agg(g.key, (
                SELECT coalesce(jsonb_agg(a.value ORDER BY a.n), '[]'::jsonb)
                FROM jsonb_array_elements(g.value) WITH ORDINALITY a (value, n)
                WHERE NOT (a.value #>> '{}') = ANY (removed))), '{}'::jsonb)
            FROM jsonb_each(OLD.groups) g)
        AND NEW.people = (
            SELECT coalesce(jsonb_object_agg(p.key, p.value), '{}'::jsonb)
            FROM jsonb_each(OLD.people) p
            WHERE NOT (p.value #>> '{}') = ANY (removed))
        AND NEW.body = (CASE
            WHEN jsonb_typeof(OLD.body -> 'groups') = 'object' THEN jsonb_set(
                OLD.body, '{groups}', (
                SELECT coalesce(jsonb_object_agg(g.key, CASE
                    WHEN jsonb_typeof(g.value -> 'people') = 'array' THEN jsonb_set(
                        g.value, '{people}', (
                            SELECT coalesce(jsonb_agg(w.value ORDER BY w.n), '[]'::jsonb)
                            FROM jsonb_array_elements(g.value -> 'people')
                                WITH ORDINALITY w (value, n)
                            WHERE NOT (jsonb_typeof(w.value) = 'string'
                                       AND (w.value #>> '{}') = ANY (names))))
                    ELSE g.value END), '{}'::jsonb)
                FROM jsonb_each(OLD.body -> 'groups') g))
            ELSE OLD.body END)
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'workspace file revision % changes only by erasing a person', OLD.revision
        USING ERRCODE = 'restrict_violation';
END
$guard$""",
    """CREATE OR REPLACE TRIGGER workspace_file_revisions_erase_only
BEFORE UPDATE ON workspace_file_revisions
FOR EACH ROW EXECUTE FUNCTION workspace_file_revisions_erase_only()""",
)


def as_created() -> tuple[str, ...]:
    """`INSTALL` as the migration writes it: each statement creates, never replaces."""
    return tuple(statement.replace("CREATE OR REPLACE ", "CREATE ", 1) for statement in INSTALL)
