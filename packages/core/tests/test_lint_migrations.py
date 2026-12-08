"""Table-driven tests for scripts/lint_migrations.py.

`scripts/` is not an importable package and pytest `testpaths` does not
include it, so the module is loaded by path.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from daimon.testing.migrations import load_migration

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "lint_migrations.py"


def _load_lint_migrations() -> ModuleType:
    spec = importlib.util.spec_from_file_location("lint_migrations", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None, "failed to build module spec"
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


lint_migrations = _load_lint_migrations()


VALID_SAFE = '''"""a migration.

downgrade: safe
"""

from __future__ import annotations

from alembic import op


def upgrade() -> None:
    op.create_table("widgets")


def downgrade() -> None:
    op.drop_table("widgets")
'''

VALID_UNSUPPORTED = '''"""a migration.

downgrade: unsupported
"""

from __future__ import annotations


def upgrade() -> None:
    pass


def downgrade() -> None:
    raise NotImplementedError("no going back")
'''

MISSING_MARKER = '''"""a migration with no marker."""

from __future__ import annotations


def upgrade() -> None:
    pass


def downgrade() -> None:
    raise NotImplementedError("no going back")
'''

INVALID_MARKER = '''"""a migration.

downgrade: TODO-declare (safe|destructive|unsupported)
"""

from __future__ import annotations


def upgrade() -> None:
    pass


def downgrade() -> None:
    raise NotImplementedError("no going back")
'''

DUPLICATE_MARKER = '''"""a migration.

downgrade: safe
downgrade: destructive
"""

from __future__ import annotations

from alembic import op


def upgrade() -> None:
    op.create_table("widgets")


def downgrade() -> None:
    op.drop_table("widgets")
'''

UNSUPPORTED_WITH_REAL_BODY = '''"""a migration.

downgrade: unsupported
"""

from __future__ import annotations

from alembic import op


def upgrade() -> None:
    op.create_table("widgets")


def downgrade() -> None:
    op.drop_table("widgets")
'''

SAFE_WITH_RAISE_BODY = '''"""a migration.

downgrade: safe
"""

from __future__ import annotations


def upgrade() -> None:
    pass


def downgrade() -> None:
    raise NotImplementedError("oops")
'''

SAFE_WITH_TRIVIAL_BODY = '''"""a migration.

downgrade: safe
"""

from __future__ import annotations


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
'''

MISSING_DOWNGRADE = '''"""a migration.

downgrade: safe
"""

from __future__ import annotations

from alembic import op


def upgrade() -> None:
    op.create_table("widgets")
'''

SYNTAX_ERROR = "def upgrade(:\n    pass\n"

VALID_MERGE_SAFE = '''"""join two branches.

downgrade: safe
"""

from __future__ import annotations

revision: str = "0003_merge"
down_revision: tuple[str, str] = ("0002_a", "0002_b")


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
'''

MERGE_DESTRUCTIVE_WITH_TRIVIAL_BODY = VALID_MERGE_SAFE.replace(
    "downgrade: safe", "downgrade: destructive"
)

SINGLE_PARENT_SAFE_WITH_TRIVIAL_BODY = VALID_MERGE_SAFE.replace(
    'down_revision: tuple[str, str] = ("0002_a", "0002_b")', 'down_revision: str = "0002_a"'
)


@pytest.mark.parametrize(
    ("source", "expected_rule"),
    [
        (MISSING_MARKER, "migrations/missing-marker"),
        (INVALID_MARKER, "migrations/invalid-marker"),
        (DUPLICATE_MARKER, "migrations/duplicate-marker"),
        (UNSUPPORTED_WITH_REAL_BODY, "migrations/marker-body-mismatch"),
        (SAFE_WITH_RAISE_BODY, "migrations/marker-body-mismatch"),
        (SAFE_WITH_TRIVIAL_BODY, "migrations/marker-body-mismatch"),
        (SINGLE_PARENT_SAFE_WITH_TRIVIAL_BODY, "migrations/marker-body-mismatch"),
        (MERGE_DESTRUCTIVE_WITH_TRIVIAL_BODY, "migrations/marker-body-mismatch"),
        (MISSING_DOWNGRADE, "migrations/missing-downgrade"),
        (SYNTAX_ERROR, "syntax-error"),
    ],
)
def test_lint_file_flags_expected_rule(tmp_path: Path, source: str, expected_rule: str) -> None:
    migration_file = tmp_path / "0001_bad.py"
    migration_file.write_text(source, encoding="utf-8")

    findings = lint_migrations.lint_file(migration_file)

    rules = {f.rule for f in findings}
    assert expected_rule in rules, f"expected {expected_rule} in {rules} for source:\n{source}"


@pytest.mark.parametrize("source", [VALID_SAFE, VALID_UNSUPPORTED, VALID_MERGE_SAFE])
def test_lint_file_produces_no_findings_for_valid_marker(tmp_path: Path, source: str) -> None:
    migration_file = tmp_path / "0001_good.py"
    migration_file.write_text(source, encoding="utf-8")

    findings = lint_migrations.lint_file(migration_file)

    assert findings == [], f"expected zero findings, got {findings}"


def test_lint_tree_over_real_versions_directory_is_clean() -> None:
    versions_dir = _REPO_ROOT / "packages" / "core" / "alembic" / "versions"

    findings = lint_migrations.lint_tree(versions_dir)

    assert findings == [], f"real migrations must be clean, got {findings}"


def test_alembic_has_one_head() -> None:
    config = Config(str(_REPO_ROOT / "alembic.ini"))
    script = ScriptDirectory.from_config(config)
    assert len(script.get_heads()) == 1
    assert all(len(revision.revision) <= 32 for revision in script.walk_revisions())


def test_github_migrations_follow_agent_avatars() -> None:
    config = Config(str(_REPO_ROOT / "alembic.ini"))
    script = ScriptDirectory.from_config(config)
    followup = script.get_revision("0076_github_connect_followup")
    assert followup is not None and followup.down_revision == "0075_pending_skill_add_one_open"
    notices = script.get_revision("0054_github_new_repo_notices")
    audit = script.get_revision("0055_github_token_audit_versions")
    teams_sites = script.get_revision("0056_teams_channel_sites")
    panel = script.get_revision("0066_github_panel_notices")
    access_requests = script.get_revision("0067_github_access_requests")
    assert notices is not None and notices.down_revision == "0053_agent_avatars"
    assert audit is not None and audit.down_revision == "0054_github_new_repo_notices"
    assert (
        teams_sites is not None and teams_sites.down_revision == "0055_github_token_audit_versions"
    )
    assert panel is not None and panel.down_revision == "0065_turn_card_recovery_failures"
    assert (
        access_requests is not None and access_requests.down_revision == "0066_github_panel_notices"
    )
    [head] = script.get_heads()
    chain = {rev.revision for rev in script.iterate_revisions(head, "base")}
    assert "0055_github_token_audit_versions" in chain, "on the line to the head"
    assert "0066_github_panel_notices" in chain, "on the line to the head"
    assert "0067_github_access_requests" in chain, "on the line to the head"
    refresh = script.get_revision("0057_github_mcp_session_refresh")
    assert refresh is not None and refresh.down_revision == "0056_teams_channel_sites"
    installation_kind = script.get_revision("0058_github_app_install_kind")
    assert installation_kind is not None
    assert installation_kind.down_revision == "0057_github_mcp_session_refresh"
    panel_audit = script.get_revision("0059_security_audit_agent_name")
    assert panel_audit is not None and panel_audit.down_revision == "0058_github_app_install_kind"
    operator_origin = script.get_revision("0062_github_connect_origin")
    assert operator_origin is not None
    assert operator_origin.down_revision == "0061_github_agent_connect"


def test_main_returns_zero_for_clean_real_tree(capsys: pytest.CaptureFixture[str]) -> None:
    versions_dir = _REPO_ROOT / "packages" / "core" / "alembic" / "versions"

    exit_code = lint_migrations.main([str(versions_dir)])

    assert exit_code == 0, "main() should return 0 against the clean real versions tree"


def test_main_returns_one_for_tree_with_violation(tmp_path: Path) -> None:
    (tmp_path / "0001_bad.py").write_text(MISSING_MARKER, encoding="utf-8")

    exit_code = lint_migrations.main([str(tmp_path)])

    assert exit_code == 1, "main() should return 1 when a violating fixture is present"


def test_finding_format_matches_file_line_rule_message_shape(tmp_path: Path) -> None:
    migration_file = tmp_path / "0001_bad.py"
    migration_file.write_text(MISSING_MARKER, encoding="utf-8")

    findings = lint_migrations.lint_file(migration_file)

    assert len(findings) == 1, "expected exactly one finding for a missing marker"
    formatted = findings[0].format()
    assert formatted.startswith(str(migration_file)), "format() should lead with the file path"
    assert "migrations/missing-marker" in formatted, "format() should include the rule id"


_VERSIONS = _REPO_ROOT / "packages" / "core" / "alembic" / "versions"


@pytest.mark.parametrize(
    ("stem", "expected"),
    [
        ("0221_routine_delivery_hold", "expand"),
        ("0220_discord_audience_facts", "expand"),
        # Replaces a trigger function 0142 created, which changes what old code runs.
        ("0217_monitored_events", "contract"),
        ("0216_usage_obs_observed_at", "contract"),
    ],
)
def test_classify_reads_the_shape_of_real_migrations(stem: str, expected: str) -> None:
    assert lint_migrations.classify_file(_VERSIONS / f"{stem}.py") == expected, stem


def test_the_store_migration_is_expand_because_its_insert_is_literal_into_a_plain_table() -> None:
    """The store records the grants it made with one INSERT of literal values into a table
    of plain columns it creates; a helper that names that table makes the INSERT, and so the
    migration, contract."""
    path = load_migration("data_store").__file__
    assert path is not None
    tree = ast.parse(Path(path).read_text(encoding="utf-8"))
    assert lint_migrations.contract_reasons(tree) == []
    upgrade = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "upgrade")
    upgrade.body.append(
        ast.parse("op.create_index('i', 'install_lent', ['role_name'], schema='data')").body[0]
    )
    reasons = [why for _, why in lint_migrations.contract_reasons(tree)]
    assert len(reasons) == 1 and "INSERT" in reasons[0], reasons


_LOCKED = "    op.execute(\"SET LOCAL lock_timeout = '5s'\")\n"
EXPAND_HEADER = '''"""a migration.

downgrade: destructive
schema: {schema}
"""

from alembic import op
import sqlalchemy as sa

'''


def _expand(body: str, schema: str = "expand") -> str:
    return (
        EXPAND_HEADER.format(schema=schema)
        + "def upgrade() -> None:\n"
        + body
        + "\n\ndef downgrade() -> None:\n    op.drop_column('t', 'c')\n"
    )


@pytest.mark.parametrize(
    ("body", "line_text"),
    [
        ("    op.drop_column('t', 'c')\n", "op.drop_column"),
        (
            "    op.execute(\"SET LOCAL lock_timeout = '5s'\")\n"
            "    op.add_column('t', sa.Column('c', sa.Text(), nullable=False))\n",
            "NOT NULL column without a server_default",
        ),
        (
            "    op.add_column('t', sa.Column('c', sa.Text(), nullable=True))\n",
            "before SET LOCAL lock_timeout",
        ),
        ("    op.execute('UPDATE t SET c = 1')\n", "UPDATE"),
        ("    op.execute(f'SELECT {1}')\n", "not a literal"),
        ("    op.create_index('ix', 't', ['c'])\n", "without concurrently"),
        (_LOCKED + "    op.execute('CREATE INDEX ix ON t (c)')\n", "without CONCURRENTLY"),
        (
            "    op.create_index('ix', 't', ['c'], unique=True, postgresql_concurrently=True)\n",
            "unique index",
        ),
        (
            _LOCKED
            + "    op.execute('CREATE TRIGGER g BEFORE INSERT ON t EXECUTE FUNCTION f()')\n",
            "trigger or policy",
        ),
        (_LOCKED + "    op.execute('CREATE POLICY p ON t AS RESTRICTIVE')\n", "trigger or policy"),
        ("    op.execute('CREATE OR REPLACE FUNCTION f() RETURNS int')\n", "OR REPLACE"),
        (
            "    op.create_table('w', sa.Column('t_id', sa.Integer(), sa.ForeignKey('t.id')))\n",
            "foreign key to an existing table",
        ),
        (
            "    op.create_table('w')\n    op.create_foreign_key('fk', 'w', 't', ['t_id'], ['id'])\n",
            "foreign key to an existing table",
        ),
        (
            _LOCKED + "    op.add_column('t', sa.Column('c', sa.Integer(), primary_key=True))\n",
            "NOT NULL",
        ),
        (
            "    session = sa.orm.Session(bind=op.get_bind())\n    session.delete(1)\n",
            "may write",
        ),
        ("    op.execute(\"COMMENT ON TABLE t IS 'a -- b'; DROP TABLE x\")\n", "DROP TABLE x"),
        # Row rules, owners and revokes are additive only on objects the file creates itself.
        ("    op.execute('ALTER TABLE t FORCE ROW LEVEL SECURITY')\n", "FORCE ROW LEVEL"),
        ("    op.execute('ALTER TABLE t ENABLE ROW LEVEL SECURITY')\n", "ENABLE ROW LEVEL"),
        ("    op.execute('ALTER FUNCTION f() OWNER TO r')\n", "OWNER TO on an object"),
        ("    op.execute('ALTER TABLE t OWNER TO r')\n", "OWNER TO on an object"),
        ("    op.execute('REVOKE ALL ON TABLE t FROM r')\n", "REVOKE on an object"),
        ("    op.execute('GRANT SELECT ON tenants TO r')\n", "GRANT on an object"),
        ("    op.execute('GRANT SELECT ON public.tenants TO r')\n", "GRANT on an object"),
        (
            "    op.execute('CREATE SCHEMA IF NOT EXISTS s')\n    op.execute('REVOKE ALL ON SCHEMA s FROM r')\n",
            "not additive",
        ),
        (
            "    op.execute('CREATE TABLE IF NOT EXISTS t (id int)')\n    op.execute('ALTER TABLE t FORCE ROW LEVEL SECURITY')\n",
            "not additive",
        ),
        (
            "    op.execute('CREATE TABLE w (id int REFERENCES t (id))')\n",
            "foreign key to an existing table",
        ),
        (
            "    op.execute('ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM r')\n",
            "ALTER DEFAULT",
        ),
        # A DO block may only make a role with no powers, take one for itself, or refuse.
        ("    op.execute('DO $$ BEGIN DROP ROLE r; END $$')\n", "DO block"),
        ("    op.execute('DO $$ BEGIN CREATE ROLE r SUPERUSER; END $$')\n", "DO block"),
        (
            "    op.execute('DO $$ BEGIN CREATE ROLE r NOLOGIN; UPDATE t SET c = 1; END $$')\n",
            "DO block",
        ),
        ("    op.execute('DO $$ BEGIN GRANT r TO s; END $$')\n", "DO block"),
        (
            "    op.execute('DO $$ BEGIN GRANT r TO CURRENT_USER WITH ADMIN OPTION; END $$')\n",
            "DO block",
        ),
        (
            "    op.execute(\"DO $$ BEGIN RAISE EXCEPTION USING MESSAGE = format('%s', t.c); END $$\")\n",
            "DO block",
        ),
        (
            "    op.execute(\"DO $$ BEGIN RAISE EXCEPTION USING MESSAGE = 'a', ERRCODE = 'x'; END $$\")\n",
            "DO block",
        ),
        ("    op.execute(f'CREATE ROLE {1}')\n", "not a literal"),
        # Literals, comments, quoted names and dollar bodies are read left to right, as
        # Postgres reads them, so none of them hides a statement from the lint.
        (
            "    op.execute('CREATE TABLE \"a\\'b\" (id int); CREATE TRIGGER g BEFORE INSERT ON t "
            "EXECUTE FUNCTION f(); CREATE TABLE \"c\\'d\" (id int)')\n",
            "spelling",
        ),
        (
            "    op.execute(\"COMMENT ON TABLE x IS '$$'; CREATE TRIGGER g BEFORE INSERT ON t "
            "EXECUTE FUNCTION f(); COMMENT ON TABLE x IS '$$'\")\n",
            "trigger or policy",
        ),
        (
            "    op.execute('CREATE TABLE /* a /* nested */ x */ fresh (id int); "
            "GRANT SELECT ON x TO r')\n",
            "spelling",
        ),
        # A DO block's condition is one of the role lookups the store needs, and nothing else.
        (
            "    op.execute(\"DO $$ BEGIN IF wipe() > 0 THEN RAISE EXCEPTION 'x'; END IF; END $$\")\n",
            "DO block",
        ),
        (
            '    op.execute("DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles UNION TABLE run_clear) '
            "THEN RAISE EXCEPTION 'x'; END IF; END $$\")\n",
            "DO block",
        ),
    ],
)
def test_expand_declared_but_not_expand_is_reported_with_its_line(
    tmp_path: Path, body: str, line_text: str
) -> None:
    path = tmp_path / "0222_x.py"
    path.write_text(_expand(body), encoding="utf-8")

    findings = [
        f for f in lint_migrations.lint_file(path) if f.rule == "migrations/expand-not-expand"
    ]

    assert findings and line_text in findings[0].message, f"{line_text!r} in {findings}"
    assert findings[0].line > 8, "the finding names the offending line, not the docstring"
    assert lint_migrations.classify_file(path) == "contract", "the classifier agrees"


def test_additive_upgrade_declared_expand_passes_and_contract_may_be_declared_loosely(
    tmp_path: Path,
) -> None:
    body = (
        "    op.execute(\"SET LOCAL lock_timeout = '5s'\")\n"
        "    op.add_column('t', sa.Column('c', sa.Text(), server_default='x', nullable=False))\n"
        "    op.create_index('ix', 't', ['c'], postgresql_concurrently=True)\n"
        "    op.create_table('w', sa.Column('t_id', sa.Integer(), sa.ForeignKey('t.id')))\n"
        "    op.execute('CREATE TRIGGER g BEFORE INSERT ON w EXECUTE FUNCTION f()')\n"
    )
    expand, contract = tmp_path / "0222_a.py", tmp_path / "0223_b.py"
    expand.write_text(_expand(body), encoding="utf-8")
    contract.write_text(_expand(body, "contract"), encoding="utf-8")

    assert lint_migrations.lint_file(expand) == [], "additive upgrade passes as expand"
    assert lint_migrations.lint_file(contract) == [], "declaring contract is always allowed"


def test_a_call_through_an_aliased_op_is_classified(tmp_path: Path) -> None:
    path = tmp_path / "0222_x.py"
    source = _expand("    o.drop_column('t', 'c')\n")
    path.write_text(source.replace("from alembic import op\n", "from alembic import op as o\n"))

    assert lint_migrations.classify_file(path) == "contract", "o is alembic's op"


def test_schema_marker_is_required_from_the_first_new_number_only(tmp_path: Path) -> None:
    source = VALID_SAFE
    old, new = tmp_path / "0233_old.py", tmp_path / "0234_new.py"
    old.write_text(source, encoding="utf-8")
    new.write_text(source, encoding="utf-8")

    assert lint_migrations.lint_file(old) == [], "files up to 0233 need no schema marker"
    assert [f.rule for f in lint_migrations.lint_file(new)] == ["migrations/missing-schema"]
    placeholder = _expand("    pass\n", "TODO-declare (expand|contract)")
    new.write_text(placeholder, encoding="utf-8")
    assert [f.rule for f in lint_migrations.lint_file(new)] == ["migrations/invalid-schema"]


def test_classify_prints_one_line_per_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "0222_x.py"
    path.write_text(_expand("    op.create_table('w')\n"), encoding="utf-8")

    assert lint_migrations.main(["--classify", str(path)]) == 0
    assert capsys.readouterr().out == f"{path}: expand\n"


def test_module_is_stdlib_only() -> None:
    source = _SCRIPT_PATH.read_text(encoding="utf-8")
    allowed_prefixes = (
        "import argparse",
        "import ast",
        "import re",
        "import sys",
        "from __future__",
        "from dataclasses",
        "from pathlib",
    )
    import_lines = [
        line
        for line in source.splitlines()
        if line.startswith("import ") or line.startswith("from ")
    ]
    for line in import_lines:
        assert line.startswith(allowed_prefixes), f"non-stdlib import found: {line!r}"


_NEW_ROLES_AND_SCHEMA = """
def _role(name: str) -> None:
    op.execute(
        sa.text(
            f\"\"\"DO $audit$ BEGIN
              IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='{name}') THEN
                IF NOT (SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname=current_user) THEN
                  RAISE EXCEPTION USING
                    MESSAGE = format('The login %I cannot create {name}.', current_user),
                    HINT = format('Run ALTER ROLE %I '
                      'CREATEROLE.', current_user);
                END IF;
                CREATE ROLE {name} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE
                  NOREPLICATION NOBYPASSRLS;
              END IF;
              IF EXISTS(SELECT 1 FROM pg_roles r WHERE r.rolname='{name}' AND (r.rolsuper
                  OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
                  OR r.rolcanlogin)) OR EXISTS(SELECT 1 FROM pg_auth_members m
                  JOIN pg_roles r ON r.oid=m.member WHERE r.rolname='{name}') THEN
                RAISE EXCEPTION 'unsafe existing role';
              END IF;
              IF NOT pg_has_role(current_user, '{name}', 'SET') THEN
                GRANT {name} TO CURRENT_USER WITH INHERIT FALSE, SET TRUE GRANTED BY CURRENT_USER;
              END IF;
            END $audit$;\"\"\"
        )
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    prefix = str(op.get_context())
    reader = f"{prefix}reader"
    _role(reader)
    op.execute("CREATE SCHEMA data")
    op.execute(f"GRANT USAGE ON SCHEMA data TO {reader}")
    op.execute("CREATE TABLE data.docs (id int PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES t (id))")
    op.execute("CREATE TABLE data.parts (id int REFERENCES data.docs (id))")
    op.execute("CREATE TABLE data.lent (grant_oid oid PRIMARY KEY, role_name name NOT NULL)")
    grant = op.get_bind().execute(sa.text("SELECT m.oid FROM pg_auth_members m WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = :role) AND m.member = (SELECT oid FROM pg_roles WHERE rolname = CURRENT_USER) AND m.grantor = m.member"), {"role": reader}).scalar()
    if grant is not None:
        op.get_bind().execute(sa.text("INSERT INTO data.lent (grant_oid, role_name) VALUES (CAST(:g AS oid), :r)"), {"g": grant, "r": reader})
    op.execute("CREATE INDEX docs_t ON data.docs (tenant_id)")
    op.execute("CREATE FUNCTION data.who() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$")
    op.execute("CREATE VIEW data.docs_v AS SELECT id FROM data.docs")
    op.execute(
        "CREATE VIEW data.t WITH (security_barrier) AS SELECT * FROM public.t "
        "WHERE tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
    )
    op.execute(f"GRANT SELECT ON data.t TO {reader}")
    for table in ("docs", "parts"):
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"CREATE POLICY p ON data.{table} FOR ALL TO {reader} USING (true)")
        op.execute(f"CREATE POLICY q ON data.{table} FOR ALL TO CURRENT_USER USING (true)")
        op.execute(f"GRANT SELECT ON data.{table} TO {reader}")
    op.execute(f"ALTER FUNCTION data.who() OWNER TO {reader}")
    op.execute(f"ALTER VIEW data.docs_v OWNER TO {reader}")
    op.execute("REVOKE ALL ON FUNCTION data.who() FROM PUBLIC")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {reader}")
    op.execute(f"GRANT INSERT, DELETE ON data.docs_v TO {reader}")
    op.execute(f"REVOKE DELETE ON data.docs_v FROM {reader}")
"""


def test_new_roles_a_schema_and_tables_with_their_owners_and_rules_are_expand(
    tmp_path: Path,
) -> None:
    """Roles, a schema, tables, owners, grants, row policies and FORCE, all on objects the
    file creates itself, read as expand; role names may come from a prefix, and a DO block
    may refuse with a message built from the login's own name."""
    path = tmp_path / "0222_x.py"
    path.write_text(
        EXPAND_HEADER.format(schema="expand")
        + _NEW_ROLES_AND_SCHEMA
        + "\n\ndef downgrade() -> None:\n    op.execute('DROP SCHEMA data CASCADE')\n",
        encoding="utf-8",
    )
    findings = [
        f for f in lint_migrations.lint_file(path) if f.rule == "migrations/expand-not-expand"
    ]
    assert findings == [], findings
    assert lint_migrations.classify_file(path) == "expand"


@pytest.mark.parametrize(
    ("first", "second", "expand"),
    [
        # A grant on a table that exists (main's) widens who reads its rows; on a table or a
        # view the file made, it does not. A revoke likewise.
        ("CREATE TABLE t (id int)", "GRANT SELECT ON t TO r", True),
        ("CREATE TABLE a (id int)", "GRANT SELECT ON b TO r", False),
        (
            "CREATE VIEW data.v WITH (security_barrier) AS SELECT * FROM public.t",
            "GRANT SELECT ON data.v TO r",
            True,
        ),
        ("CREATE VIEW data.v AS SELECT * FROM public.t", "GRANT SELECT ON public.t TO r", False),
        ("CREATE TABLE a (id int)", "GRANT SELECT ON ALL TABLES IN SCHEMA public TO r", False),
        ("GRANT SELECT ON t TO r", "REVOKE SELECT ON t FROM r", False),
        ("CREATE TABLE t (id int)", "REVOKE ALL ON t FROM r", True),
        ("CREATE TABLE t (id int)", "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO r", False),
        # An object is its qualified name, and a function also its argument types, so a
        # same-named object in another schema or overload is someone else's.
        ("CREATE TABLE data.t (id int)", "REVOKE ALL ON data.t FROM r", True),
        ("CREATE TABLE data.t (id int)", "REVOKE ALL ON t FROM r", False),
        ("GRANT SELECT ON data.t TO r", "REVOKE SELECT ON public.t FROM r", False),
        ("CREATE TABLE data.t (id int)", "ALTER TABLE data.t OWNER TO r", True),
        ("CREATE TABLE data.t (id int)", "ALTER TABLE t OWNER TO r", False),
        ("CREATE TABLE data.t (id int)", "CREATE POLICY p ON data.t USING (true)", True),
        ("CREATE TABLE data.t (id int)", "CREATE POLICY p ON public.t USING (true)", False),
        # A table the file makes in main's schema is its own, as in another schema.
        ("CREATE TABLE public.dir_t (id int)", "GRANT SELECT ON public.dir_t TO r", True),
        (
            "CREATE TABLE public.dir_t (id int)",
            "CREATE POLICY p ON public.dir_t USING (true)",
            True,
        ),
        (
            "CREATE TABLE public.dir_t (id int)",
            "ALTER TABLE public.dir_t FORCE ROW LEVEL SECURITY",
            True,
        ),
        (
            "CREATE TABLE public.dir_t (id int)",
            "ALTER TABLE public.tenants FORCE ROW LEVEL SECURITY",
            False,
        ),
        (
            "CREATE TABLE public.dir_t (id int)",
            "CREATE TRIGGER g AFTER INSERT ON public.dir_t FOR EACH ROW EXECUTE FUNCTION public.f()",
            True,
        ),
        (
            "CREATE TABLE public.dir_t (id int)",
            "CREATE TRIGGER g AFTER INSERT ON public.tenants FOR EACH ROW EXECUTE FUNCTION public.f()",
            False,
        ),
        (
            "CREATE FUNCTION data.f(q text, n int) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "REVOKE ALL ON FUNCTION data.f(text, integer) FROM PUBLIC",
            True,
        ),
        (
            "CREATE FUNCTION data.f(q text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "REVOKE ALL ON FUNCTION data.f(integer) FROM PUBLIC",
            False,
        ),
        (
            "CREATE FUNCTION data.f(q text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "REVOKE ALL ON FUNCTION public.f(text) FROM PUBLIC",
            False,
        ),
        (
            "CREATE FUNCTION data.f(q text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "ALTER FUNCTION data.f(integer) OWNER TO r",
            False,
        ),
        # Only a plain CREATE makes an object: a replacement takes over one that may exist.
        ("CREATE OR REPLACE VIEW data.v AS SELECT 1", "REVOKE SELECT ON data.v FROM r", False),
        (
            "CREATE VIEW data.v AS SELECT 1; CREATE OR REPLACE VIEW data.v AS SELECT 2",
            "REVOKE SELECT ON data.v FROM r",
            True,
        ),
        # An argument's type keeps its schema, and a quoted name its case, as Postgres reads them.
        (
            "CREATE FUNCTION data.f(x a.one) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "GRANT EXECUTE ON FUNCTION data.f(b.one) TO r",
            False,
        ),
        (
            "CREATE FUNCTION data.f(x a.one) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
            "GRANT EXECUTE ON FUNCTION data.f(a.one) TO r",
            True,
        ),
        ('CREATE TABLE "Tenants" (id int)', "GRANT SELECT ON tenants TO r", False),
        ('CREATE TABLE "Tenants" (id int)', 'GRANT SELECT ON "Tenants" TO r', True),
        ("CREATE TABLE Tenants (id int)", 'GRANT SELECT ON "tenants" TO r', True),
        # A table op.create_table makes is the file's own.
        (
            "op.create_table('widgets', sa.Column('id', sa.Integer))",
            "GRANT SELECT ON widgets TO r",
            True,
        ),
        (
            "op.create_table('widgets', sa.Column('id', sa.Integer))",
            "GRANT SELECT ON gadgets TO r",
            False,
        ),
        (
            "op.create_table('widgets', sa.Column('id', sa.Integer), if_not_exists=False)",
            "GRANT SELECT ON widgets TO r",
            True,
        ),
    ],
)
def test_a_grant_or_revoke_is_expand_only_on_an_object_this_file_created(
    tmp_path: Path, first: str, second: str, expand: bool
) -> None:
    """A GRANT or REVOKE is additive only on an object the file creates: a view of main's
    table may be granted, the table itself not; a default privilege never is."""
    path = tmp_path / "0222_x.py"
    lines = (s if s.startswith("op.") else f"op.execute({s!r})" for s in (first, second))
    path.write_text(_expand("".join(f"    {line}\n" for line in lines)), encoding="utf-8")
    findings = [
        f for f in lint_migrations.lint_file(path) if f.rule == "migrations/expand-not-expand"
    ]
    assert (findings == []) is expand, findings


_PLAIN = "CREATE TABLE w (grant_oid oid PRIMARY KEY, role_name name NOT NULL)"
_WIPE = (
    "CREATE FUNCTION wipe() RETURNS int LANGUAGE sql AS $$ DELETE FROM public.tenants; SELECT 1 $$"
)
_OWN_GRANT = (
    "SELECT m.oid FROM pg_auth_members m WHERE m.roleid = (SELECT oid FROM pg_roles "
    "WHERE rolname = :role) AND m.member = (SELECT oid FROM pg_roles WHERE rolname = "
    "CURRENT_USER) AND m.grantor = m.member"
)


@pytest.mark.parametrize(
    ("statements", "expand"),
    [
        # Literal values, bound parameters, casts of them and the session's role.
        ([_PLAIN, "INSERT INTO w (grant_oid, role_name) VALUES (1, 'a'), (2, 'b')"], True),
        (
            [_PLAIN, "INSERT INTO w (grant_oid, role_name) VALUES (CAST(:g AS oid), CURRENT_USER)"],
            True,
        ),
        (["CREATE TABLE data.w (id int)", "INSERT INTO data.w (id) VALUES (1)"], True),
        # Anything that may run more than that.
        ([_PLAIN, "INSERT INTO w (grant_oid) SELECT setval('public.existing_seq', 1)"], False),
        ([_PLAIN, _WIPE, "INSERT INTO w (grant_oid) VALUES (wipe())"], False),
        ([_PLAIN, "INSERT INTO w (grant_oid) VALUES ((SELECT 1))"], False),
        ([_PLAIN, "INSERT INTO w (grant_oid) VALUES (1) RETURNING grant_oid"], False),
        ([_PLAIN, "INSERT INTO w (grant_oid) VALUES (1) ON CONFLICT DO NOTHING"], False),
        (
            [
                "CREATE TABLE w (id int, at timestamptz DEFAULT now())",
                "INSERT INTO w (id) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "CREATE TRIGGER t AFTER INSERT ON w FOR EACH ROW EXECUTE FUNCTION wipe()",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "INSERT INTO w (grant_oid) VALUES (1)",
                "CREATE TRIGGER t AFTER INSERT ON w FOR EACH ROW EXECUTE FUNCTION wipe()",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "CREATE POLICY p ON w FOR ALL TO r USING (true) WITH CHECK (wipe() > 0)",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "CREATE INDEX i ON w ((wipe() + grant_oid::int))",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        # Only the listed statements may name the table: its row rules, owner and grants.
        (
            [
                _PLAIN,
                "ALTER TABLE w ENABLE ROW LEVEL SECURITY",
                "ALTER TABLE w FORCE ROW LEVEL SECURITY",
                "ALTER TABLE w OWNER TO r",
                "CREATE POLICY p ON w FOR ALL TO CURRENT_USER USING (true) WITH CHECK (true)",
                "GRANT SELECT ON w TO r",
                "REVOKE ALL ON w FROM PUBLIC",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            True,
        ),
        ([_PLAIN, "COMMENT ON TABLE w IS 'x'", "INSERT INTO w (grant_oid) VALUES (1)"], False),
        (
            [
                _PLAIN,
                "CREATE VIEW v AS SELECT grant_oid FROM w",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        # Any Alembic helper that names the table, or a table it names that cannot be read.
        (
            [
                _PLAIN,
                "op.create_index('i', 'w', ['role_name'])",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "op.create_check_constraint('c', 'w', 'wipe() > 0')",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                "op.create_unique_constraint('u', 'w', ['role_name'])",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                _WIPE,
                "op.add_column('w', sa.Column('x', sa.Integer(), server_default=sa.text('wipe()')))",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                _PLAIN,
                "op.create_index('i', str(op.get_context()), ['role_name'])",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [_PLAIN, "op.run_async(print)", "INSERT INTO w (grant_oid) VALUES (1)"],
            False,
        ),
        # A name in a spelling the lint does not read exactly may be the table: none is exempt.
        (
            [
                "CREATE TABLE u (id int)",
                "CREATE TABLE fresh (grant_oid oid PRIMARY KEY)",
                _WIPE,
                'CREATE TRIGGER t BEFORE INSERT ON public.U&"fr\\0065sh" FOR EACH ROW '
                "EXECUTE FUNCTION wipe()",
                "INSERT INTO public.fresh (grant_oid) VALUES (1)",
            ],
            False,
        ),
        (
            [
                "CREATE TABLE u (id int)",
                "CREATE TABLE fresh (grant_oid oid PRIMARY KEY)",
                _WIPE,
                "CREATE TRIGGER t BEFORE INSERT ON public.U&\"fr!0065sh\" UESCAPE '!' "
                "FOR EACH ROW EXECUTE FUNCTION wipe()",
                "INSERT INTO public.fresh (grant_oid) VALUES (1)",
            ],
            False,
        ),
        ([_PLAIN, 'CREATE TABLE "a""b" (id int)', "INSERT INTO w (grant_oid) VALUES (1)"], False),
        (
            [
                "CREATE TABLE public (id int)",
                _PLAIN,
                _WIPE,
                "CREATE TRIGGER t BEFORE INSERT ON public /* the table */ . w FOR EACH ROW "
                "EXECUTE FUNCTION wipe()",
                "INSERT INTO w (grant_oid) VALUES (1)",
            ],
            False,
        ),
        # Into a table this file did not make, or did not make with a plain CREATE TABLE.
        (["CREATE TABLE w (id int)", "INSERT INTO tenants (id) VALUES (1)"], False),
        (
            ["CREATE TABLE IF NOT EXISTS tenants (id int)", "INSERT INTO tenants (id) VALUES (1)"],
            False,
        ),
        (
            ["op.create_table('w', sa.Column('id', sa.Integer))", "INSERT INTO w (id) VALUES (1)"],
            False,
        ),
    ],
)
def test_an_insert_is_expand_only_with_literal_values_into_a_plain_table_this_file_created(
    tmp_path: Path, statements: list[str], expand: bool
) -> None:
    """Rows in a table the file made reach no old code, but the INSERT may run code that does:
    a function in its values or source, a default, a trigger, an index, a constraint or a row
    policy's check. Only literal values into a table of plain columns read as expand, and only
    while every other statement or helper that names the table is one of a short list."""
    path = tmp_path / "0222_x.py"
    lines = (s if s.startswith("op.") else f"op.execute({s!r})" for s in statements)
    path.write_text(_expand("".join(f"    {line}\n" for line in lines)), encoding="utf-8")
    messages = [f.message for f in lint_migrations.lint_file(path)]
    assert (messages == []) is expand, messages
    if not expand:
        assert any("INSERT" in m for m in messages), messages


@pytest.mark.parametrize(
    ("statement", "expand"),
    [
        (_OWN_GRANT, True),
        (_OWN_GRANT.replace(" WHERE", "\n   where").replace(" = ", "="), True),
        ("SELECT setval('public.existing_seq', 1)", False),
        ("SELECT oid FROM pg_roles UNION TABLE data.run_clear", False),
        ("WITH r AS (SELECT oid FROM pg_roles) SELECT oid FROM r", False),
        (
            "SELECT oid FROM pg_roles WHERE oid = (SELECT oid FROM pg_roles UNION TABLE run_clear)",
            False,
        ),
        ("SELECT m.oid FROM pg_auth_members m", False),
        ("SELECT oid FROM tenants", False),
        ("SELECT oid INTO copied FROM pg_roles", False),
        ("SELECT r.oid FROM pg_roles r, tenants t", False),
        ("SELECT oid FROM pg_roles WHERE rolname = 'a'::regrole::text", False),
    ],
)
def test_a_select_is_expand_only_as_a_plain_read_of_the_role_catalogs(
    tmp_path: Path, statement: str, expand: bool
) -> None:
    """A migration may look up the grant of a role it made itself, in exactly the store's
    words; any other read may call a function or reach a table, so it is not additive."""
    path = tmp_path / "0222_x.py"
    path.write_text(_expand(f"    op.execute({statement!r})\n"), encoding="utf-8")
    assert (lint_migrations.lint_file(path) == []) is expand


_TABLE = "sa.Column('id', sa.Integer)"
_DO_CREATE = (
    "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_class WHERE relname = 'tenants') THEN "
    "CREATE TABLE tenants (id int); END IF; END $$"
)


@pytest.mark.parametrize(
    ("first", "second", "finding"),
    [
        (
            f"op.create_table('tenants', {_TABLE}, if_not_exists=True)",
            "GRANT SELECT ON tenants TO r",
            "GRANT",
        ),
        (
            f"op.create_table('tenants', {_TABLE}, if_not_exists=True)",
            "REVOKE ALL ON tenants FROM r",
            "REVOKE",
        ),
        (
            f"op.create_table('tenants', {_TABLE}, if_not_exists=bool(1))",
            "GRANT SELECT ON tenants TO r",
            "GRANT",
        ),
        (f"op.create_table('tenants', {_TABLE}, **{{}})", "REVOKE ALL ON tenants FROM r", "REVOKE"),
        ("CREATE TABLE IF NOT EXISTS tenants (id int)", "GRANT SELECT ON tenants TO r", "GRANT"),
        ("CREATE TABLE IF NOT EXISTS tenants (id int)", "REVOKE ALL ON tenants FROM r", "REVOKE"),
        ("CREATE SCHEMA IF NOT EXISTS data", "GRANT USAGE ON SCHEMA data TO r", "GRANT"),
        (
            "CREATE SCHEMA IF NOT EXISTS data",
            "REVOKE ALL ON ALL TABLES IN SCHEMA data FROM r",
            "REVOKE",
        ),
        ("CREATE SEQUENCE IF NOT EXISTS s", "GRANT USAGE ON SEQUENCE s TO r", "GRANT"),
        ("CREATE OR REPLACE VIEW v AS SELECT 1", "GRANT SELECT ON v TO r", "GRANT"),
        (_DO_CREATE, "GRANT SELECT ON tenants TO r", "GRANT"),
        (_DO_CREATE, "REVOKE ALL ON tenants FROM r", "REVOKE"),
    ],
)
def test_a_conditional_creation_does_not_make_the_object_the_files_own(
    tmp_path: Path, first: str, second: str, finding: str
) -> None:
    """An object made only if it is absent may be one that exists (main's `tenants`): a grant
    or revoke on it after the creation is not additive. Unconditional creation only."""
    path = tmp_path / "0222_x.py"
    lines = (s if s.startswith("op.") else f"op.execute({s!r})" for s in (first, second))
    path.write_text(_expand("".join(f"    {line}\n" for line in lines)), encoding="utf-8")
    messages = [f.message for f in lint_migrations.lint_file(path)]
    assert any(f"{finding} on an object this file did not create" in m for m in messages), messages


if "lint_migrations" in sys.modules:
    del sys.modules["lint_migrations"]
