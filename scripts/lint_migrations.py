"""AST lint over Alembic migration markers.

Every file under ``packages/core/alembic/versions/`` must declare a
``downgrade: safe|destructive|unsupported`` marker line inside its module
docstring, and the declared value is cross-checked by AST against the shape
of the migration's ``downgrade()`` body. Migrations numbered ``_SCHEMA_FROM`` or
above also declare ``schema: expand|contract``, checked against what ``upgrade()``
does: ``expand`` only adds, so old and new code both run on it. ``--classify FILE...``
prints each file's class. stdlib-only; CI-shaped (default path:
packages/core/alembic/versions).
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from dataclasses import dataclass
from pathlib import Path

_MARKER_RE = re.compile(r"^downgrade:\s*(?P<value>.+?)\s*$")
_VALID_MARKER_VALUES = {"safe", "destructive", "unsupported"}
_SCHEMA_RE = re.compile(r"^schema:\s*(?P<value>.+?)\s*$")
_VALID_SCHEMA_VALUES = {"expand", "contract"}
# Main's head was 0233 when `schema:` became required; older files stay untouched.
_SCHEMA_FROM = 234
_NUMBERED_RE = re.compile(r"^(\d+)[a-z]?_")


@dataclass(frozen=True)
class Finding:
    file: str
    line: int
    rule: str
    message: str

    def format(self) -> str:
        return f"{self.file}:{self.line}: {self.rule}: {self.message}"


def _find_markers(
    docstring_node: ast.Constant, docstring: str, pattern: re.Pattern[str] = _MARKER_RE
) -> list[tuple[int, str]]:
    """Return (line, value) for every marker-shaped line in the docstring."""
    matches: list[tuple[int, str]] = []
    for offset, line in enumerate(docstring.splitlines()):
        m = pattern.match(line.strip())
        if m:
            matches.append((docstring_node.lineno + offset, m.group("value")))
    return matches


def _is_raise_not_implemented(stmt: ast.stmt) -> bool:
    if not isinstance(stmt, ast.Raise) or stmt.exc is None:
        return False
    exc = stmt.exc
    if isinstance(exc, ast.Call):
        exc = exc.func
    return isinstance(exc, ast.Name) and exc.id == "NotImplementedError"


def _is_trivial_stmt(stmt: ast.stmt) -> bool:
    if isinstance(stmt, ast.Pass):
        return True
    if not isinstance(stmt, ast.Expr) or not isinstance(stmt.value, ast.Constant):
        return False
    return stmt.value.value is Ellipsis


def _body_without_docstring(func: ast.FunctionDef) -> list[ast.stmt]:
    body = func.body
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        return body[1:]
    return body


def _is_merge_revision(tree: ast.Module) -> bool:
    """True when the module's ``down_revision`` is a tuple of two or more parents.

    An Alembic merge revision only joins branches: it has no schema change of
    its own, so its downgrade (back to both parents) is a safe no-op.
    """
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            name, value = node.target.id, node.value
        elif (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            name, value = node.targets[0].id, node.value
        else:
            continue
        if name == "down_revision":
            return isinstance(value, ast.Tuple) and len(value.elts) >= 2
    return False


def _classify_downgrade_body(func: ast.FunctionDef) -> str:
    """Classify the downgrade() body as 'raises', 'trivial', or 'real'."""
    body = _body_without_docstring(func)
    if not body:
        return "trivial"
    if len(body) == 1 and _is_raise_not_implemented(body[0]):
        return "raises"
    if all(_is_trivial_stmt(stmt) for stmt in body):
        return "trivial"
    return "real"


# SQL read left to right as Postgres reads it, in one pass: a literal, a quoted name, a
# comment and a dollar-quoted body each end where Postgres ends them, so a quote or `$$` in one
# of them cannot hide a statement. Literals become `''` (lines of them, which SQL joins, one),
# quoted names stay, comments become a space and bodies `$$ $$`. A nested comment leaves a
# `*/`, which `_odd_spelling` refuses.
_SQL_TOKEN = re.compile(
    r"'(?:[^']|'')*'"
    r'|"(?:[^"]|"")*"'
    r"|--[^\n]*"
    r"|/\*.*?\*/"
    r"|\$\$.*?\$\$"
    r"|\$(?P<tag>[A-Za-z_]\w*)\$.*?\$(?P=tag)\$",
    re.DOTALL,
)


def _plain_sql(sql: str) -> str:
    def blank(token: re.Match[str]) -> str:
        text = token.group(0)
        if text.startswith("'"):
            return "''"
        if text.startswith('"'):
            return text
        return "$$ $$" if text.startswith("$") else " "

    return re.sub(r"''(?:[ \t]*\n\s*'')+", "''", _SQL_TOKEN.sub(blank, sql))


# A name the lint reads exactly is a plain word or a quoted word, of at most 63 ASCII letters,
# digits or underscores, with nothing between its parts but a dot. Any other spelling (U&"…",
# UESCAPE, doubled or stray quotes, an E'…' literal, a comment or space inside a qualified name,
# a `$` in a word, a nested comment, a longer name, which Postgres cuts) may name an object
# the lint takes for another, so the statement is not additive.
_ODD_SPELLINGS = (
    (re.compile(r"[^\x00-\x7f]"), "a character outside ASCII"),
    (re.compile(r'"(?!\w{1,63}")(?:[^"]|"")*"', re.ASCII), "a quoted name that is not a word"),
    (re.compile(r"\b(?:U&|E)(?='|\")|\bUESCAPE\b", re.IGNORECASE), "an escaped name or literal"),
    (re.compile(r"/\*|\*/"), "a nested comment"),
    (re.compile(r'[\w"]\s+\.\s*[\w"]|[\w"]\s*\.\s+[\w"]'), "a qualified name with a gap"),
    (re.compile(r"\b[A-Za-z_]\w{63}", re.ASCII), "a name longer than 63 characters"),
)


def _odd_spelling(statement: str) -> str | None:
    """Why a statement, read by `_plain_sql`, names something in a spelling the lint does not
    read exactly; None when every name is plain."""
    for form, why in _ODD_SPELLINGS:
        if form.search(statement):
            return why
    rest = re.sub(r'"\w+"', "", statement).replace("''", "").replace("$$ $$", "")
    if '"' in rest or "'" in rest:
        return "a quote that does not close"
    if "$" in rest:
        return "a `$` outside a quoted body"
    return None


_LOCK_TIMEOUT = re.compile(r"SET\s+LOCAL\s+lock_timeout\b", re.IGNORECASE)
# Replacing a function changes what old code calls, so only a new one is expand.
_PLAIN_EXPAND_SQL = re.compile(
    r"(CREATE\s+(FUNCTION|(OR\s+REPLACE\s+)?VIEW)|GRANT|COMMENT\s+ON)\b", re.IGNORECASE
)
_INDEX_SQL = re.compile(r"CREATE\s+(?P<unique>UNIQUE\s+)?INDEX\b", re.IGNORECASE)
_BEHAVIOUR_SQL = re.compile(
    r"CREATE\s+(OR\s+REPLACE\s+)?(CONSTRAINT\s+)?TRIGGER\b|CREATE\s+POLICY\b", re.IGNORECASE
)
_QUALIFIED = r'(?:(?P<schema>"[^"]+"|\w+)\.)?(?P<table>"[^"]+"|\w+)'
_ON_TABLE = re.compile(r"\bON\s+(?:ONLY\s+)?" + _QUALIFIED, re.IGNORECASE)
_ENABLE_RLS = re.compile(
    r"ALTER\s+TABLE\s+(ONLY\s+)?" + _QUALIFIED + r"\s+(ENABLE|FORCE)\s+ROW\s+LEVEL\s+SECURITY\b",
    re.IGNORECASE,
)
# Rows in a table the file created reach no old code, but an INSERT may run code that does: a
# function in its values or source, a default, a trigger, an index, a constraint or a row
# policy's check. So an INSERT is expand only as literal values (literals, bound parameters,
# casts of them to a built-in type, the session's role) into a table of plain columns the file
# made by CREATE TABLE, and only while every statement and Alembic helper of the file that
# names the table is one the INSERT runs nothing through (`_names_only`).
_PLAIN_TYPE = (
    r"(?:oid|name|text|uuid|bigint|integer|int|smallint|boolean|bool|timestamptz|jsonb|bytea)"
)
_PLAIN_COLUMN = re.compile(
    r'\s*(?:\w+|"[^"]+")\s+' + _PLAIN_TYPE + r"(?:\s+NOT\s+NULL|\s+PRIMARY\s+KEY)*\s*",
    re.IGNORECASE,
)
_PLAIN_KEY = re.compile(r'\s*(?:PRIMARY\s+KEY|UNIQUE)\s*\(\s*[\w\s,"]+\)\s*', re.IGNORECASE)
_BASE_VALUE = r"(?:'(?:[^']|'')*'|-?\d+(?:\.\d+)?|TRUE|FALSE|NULL|:\w+|CURRENT_USER|SESSION_USER)"
_VALUE = (
    rf"(?:CAST\s*\(\s*{_BASE_VALUE}\s+AS\s+{_PLAIN_TYPE}\s*\)"
    rf"|{_BASE_VALUE}(?:\s*::\s*{_PLAIN_TYPE})?)"
)
_ROW = rf"\(\s*{_VALUE}(?:\s*,\s*{_VALUE})*\s*\)"
_INSERT_INTO = re.compile(r"\s*INSERT\s+INTO\s+" + _QUALIFIED, re.IGNORECASE)
_INSERT_VALUES = re.compile(
    r"\s*INSERT\s+INTO\s+"
    + _QUALIFIED
    + r'\s*(?:\(\s*[\w\s,"]*\))?\s*VALUES\s*'
    + _ROW
    + r"(?:\s*,\s*"
    + _ROW
    + r")*\s*",
    re.IGNORECASE,
)
# The statements besides its plain CREATE TABLE and the INSERT that may name such a table: row
# security turned on, a new owner, a policy whose checks are constants, a grant or revoke, a
# drop. Anything else (an index, a constraint, a trigger, a rule, a view, a comment) does not.
_RLS_OR_OWNER = re.compile(
    r"ALTER\s+TABLE\s+(?:ONLY\s+)?"
    + _QUALIFIED
    + r"\s+(?:(?:ENABLE|FORCE)\s+ROW\s+LEVEL\s+SECURITY|OWNER\s+TO\s+[\w{}\"]+)\s*",
    re.IGNORECASE,
)
_CONSTANT_POLICY = re.compile(
    r"CREATE\s+POLICY\s+\w+\s+ON\s+"
    + _QUALIFIED
    + r"(?:\s+AS\s+(?:PERMISSIVE|RESTRICTIVE))?(?:\s+FOR\s+\w+)?"
    r"(?:\s+TO\s+[\w\s,{}\"]+?)?(?:\s+USING\s*\(\s*(?:true|false)\s*\))?"
    r"(?:\s+WITH\s+CHECK\s*\(\s*(?:true|false)\s*\))?\s*",
    re.IGNORECASE,
)
_DROP_TABLE = re.compile(
    r"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?[\w\s.,\"]+?(?:\s+(?:CASCADE|RESTRICT))?\s*", re.IGNORECASE
)
# op.<name> -> where it names a table: the store's INSERT is not exempt on a table any helper
# names, and a helper not listed here, or a table name that is not a literal, may name any.
_HELPER_TABLES: dict[str, tuple[tuple[int, str], ...]] = {
    "create_table": ((0, "table_name"),),
    "drop_table": ((0, "table_name"),),
    "add_column": ((0, "table_name"),),
    "drop_column": ((0, "table_name"),),
    "alter_column": ((0, "table_name"),),
    "create_index": ((1, "table_name"),),
    "drop_index": ((1, "table_name"),),
    "batch_alter_table": ((0, "table_name"),),
    "create_foreign_key": ((1, "source_table"), (2, "referent_table")),
    "create_check_constraint": ((1, "table_name"),),
    "create_unique_constraint": ((1, "table_name"),),
    "create_primary_key": ((1, "table_name"),),
    "drop_constraint": ((1, "table_name"),),
}


def _normal(sql: str) -> str:
    """SQL with its spacing and case made one, to compare with a form written here."""
    return re.sub(r"\s*([=(),])\s*", r"\1", " ".join(sql.split())).lower()


# The one read a migration may run, as an exact template: the store's lookup of the grant of a
# role the migration login made itself, its two catalog subqueries included. It reads
# `pg_auth_members` and `pg_roles` and calls nothing; any other read is not additive.
_OWN_GRANT_LOOKUP = _normal(
    "SELECT m.oid FROM pg_auth_members m"
    " WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = :role)"
    " AND m.member = (SELECT oid FROM pg_roles WHERE rolname = CURRENT_USER)"
    " AND m.grantor = m.member"
)
# The conditions a DO block may test, each read with its literals blanked: the store's lookups
# of a role, its powers and memberships, and the migration login's own grants. Nothing else,
# so a condition cannot call a function or read a table.
_DO_CONDITIONS = frozenset(
    _normal(condition)
    for condition in (
        "IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='') THEN",
        "IF NOT (SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname=current_user) THEN",
        "IF EXISTS(SELECT 1 FROM pg_roles r WHERE r.rolname='' AND (r.rolsuper OR r.rolcreatedb"
        " OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls OR r.rolcanlogin))"
        " OR EXISTS(SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member"
        " WHERE r.rolname='') THEN",
        "IF EXISTS(SELECT 1 FROM pg_auth_members m"
        " WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = '')"
        " AND m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)"
        " AND m.grantor = m.member AND NOT m.set_option) THEN",
        "IF NOT pg_has_role(current_user, '', '') THEN",
    )
)
# What a migration may create outright, and the names it then owns: later statements of the
# same file may hand those objects to a role, revoke from them, or put row rules on them.
_CREATE_SCHEMA = re.compile(r'CREATE\s+SCHEMA\s+(?!IF\b)(?P<name>"[^"]+"|\w+)', re.IGNORECASE)
_OR_REPLACE = re.compile(r"CREATE\s+OR\s+REPLACE\b", re.IGNORECASE)
_CREATE_OBJECT = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:UNLOGGED\s+)?(?P<kind>TABLE|FUNCTION|VIEW|SEQUENCE)\s+"
    r"(?!IF\b)(?P<name>(?:\"?\w+\"?\.)?\"?\w+\"?)",
    re.IGNORECASE,
)
_NEW_TABLE_REFERENCES = re.compile(r"\bREFERENCES\s+" + _QUALIFIED, re.IGNORECASE)
_OWNER_TO = re.compile(
    r"ALTER\s+(?P<kind>TABLE|VIEW|FUNCTION|SEQUENCE)\s+(?P<name>.+?)\s+OWNER\s+TO\b",
    re.IGNORECASE | re.DOTALL,
)
# A grant or revoke on objects: what it names, which privileges, which roles. Either is
# additive only on objects the same file created: a grant on a table of main's widens who
# reads rows that exist, and a revoke takes a right away from old code.
_PRIVILEGE_ON = re.compile(
    r"(?P<verb>GRANT|REVOKE)\s+(?P<privs>.+?)\s+ON\s+(?P<objs>.+?)\s+(?:TO|FROM)\s+"
    r"(?P<who>.+?)(?:\s+(?:WITH\s+GRANT\s+OPTION|CASCADE|RESTRICT))?\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_OBJECT_KIND = re.compile(
    r"^(?:(?P<all>ALL\s+(?:TABLES|SEQUENCES|FUNCTIONS|ROUTINES)\s+IN\s+SCHEMA)"
    r"|TABLE|FUNCTION|SEQUENCE|SCHEMA|VIEW)\s+",
    re.IGNORECASE,
)


def _split(items: str) -> list[str]:
    """A comma list, not split inside parentheses (a function's argument types)."""
    out: list[str] = []
    depth, part = 0, ""
    for ch in items:
        depth += (ch == "(") - (ch == ")")
        if ch == "," and depth == 0:
            out.append(part.strip())
            part = ""
        else:
            part += ch
    return [*out, part.strip()] if part.strip() else out


def _unquote(name: str) -> str:
    """An identifier as Postgres keeps it: folded to lower case unless it is quoted."""
    name = name.strip()
    if len(name) > 1 and name.startswith('"') and name.endswith('"'):
        return name[1:-1].replace('""', '"')
    return name.lower()


def _relation_key(name: str, schema: str | None = None) -> str:
    """A table, view or sequence by its qualified name: ``schema.name``, ``public`` when the
    statement names no schema, so `data.t` and `public.t` are two objects."""
    parts = [_unquote(p) for p in name.strip().split(".")]
    if len(parts) == 1:
        parts = [_unquote(schema) if schema else "public", parts[0]]
    return ".".join(parts[-2:])


_MANY_WORD_TYPES = (
    "double precision", "character varying", "bit varying",
    "timestamp with time zone", "timestamp without time zone",
    "time with time zone", "time without time zone",
)  # fmt: skip
_TYPE_ALIASES = {
    "int": "integer", "int4": "integer", "int8": "bigint", "int2": "smallint",
    "bool": "boolean", "float8": "double precision", "float4": "real",
    "varchar": "character varying", "timestamptz": "timestamp with time zone",
    "timestamp": "timestamp without time zone", "timetz": "time with time zone",
}  # fmt: skip


def _arg_type(arg: str) -> str:
    """One argument's type, without its name, mode, default or size, read the same way in a
    CREATE and a GRANT, so `q text` and `text` are one type. A type keeps its schema, as
    Postgres does (`a.one` and `b.one` are two types), but for `pg_catalog`'s own."""
    arg = re.split(r"\s+DEFAULT\s+|=", arg, maxsplit=1, flags=re.IGNORECASE)[0]
    words = re.sub(r"\(.*?\)", "", arg).split()
    if words and words[0].lower() in {"in", "out", "inout", "variadic"}:
        words = words[1:]
    spoken = " ".join(words).lower().replace('"', "")
    found = next((t for t in _MANY_WORD_TYPES if spoken.endswith(t)), None)
    if found is None and words:
        found = ".".join(_unquote(part) for part in words[-1].split(".")).removeprefix(
            "pg_catalog."
        )
    found = found or ""
    return _TYPE_ALIASES.get(found, found)


def _function_key(text: str) -> str:
    """A function by its qualified name and argument types: ``schema.name(type,type)``."""
    head, _, rest = text.strip().partition("(")
    key = _relation_key(head)
    if not _:
        return key
    depth, inner = 1, ""
    for ch in rest:
        depth += (ch == "(") - (ch == ")")
        if depth == 0:
            break
        inner += ch
    return f"{key}({','.join(_arg_type(a) for a in _split(inner))})"


def _object_key(kind: str, text: str) -> str:
    return _function_key(text) if kind.upper() == "FUNCTION" else _relation_key(text)


def _privilege_triples(statement: str) -> tuple[str, set[tuple[str, str, str]]] | None:
    """(GRANT or REVOKE, its (object, privilege, role) triples) for a grant or revoke on
    objects; None for anything else (a role membership has no ON). An object is its qualified
    name, and a function also its argument types."""
    m = _PRIVILEGE_ON.match(" ".join(statement.split()))
    if m is None:
        return None
    objs = m.group("objs")
    kind = _OBJECT_KIND.match(objs)
    word = kind.group(0).split()[0].upper() if kind else "TABLE"
    every = kind is not None and kind.group("all") is not None
    names = [n for n in _split(objs[kind.end() :] if kind else objs) if n]
    if every:
        keys = {"ALL IN " + _unquote(n) for n in names}
    elif word == "SCHEMA":
        keys = {"SCHEMA " + _unquote(n) for n in names}
    else:
        keys = {_object_key(word, n) for n in names}
    privs = {" ".join(p.upper().split()) for p in _split(m.group("privs"))}
    privs = {"ALL" if p.startswith("ALL") else p for p in privs}
    who = {w.strip().strip('"') for w in _split(m.group("who"))}
    triples = {(o, p, r) for o in keys for p in privs for r in who}
    return m.group("verb").upper(), triples


# `DO` blocks are allowed for exactly the statements that create a role if it is absent, check
# an existing one, and let the migrator hand objects to it; nothing else may hide in one.
_DO_BLOCK = re.compile(
    r"\s*DO\s+\$(?P<tag>\w*)\$(?P<body>.*?)\$(?P=tag)\$\s*;?\s*$", re.DOTALL | re.IGNORECASE
)
_DO_IF = re.compile(r"(?<!END )\bIF\b.*?\bTHEN\b", re.IGNORECASE | re.DOTALL)
# A refusal's message, hint or detail: a literal, or `format` of one with the login's name.
_RAISE_PART = r"(MESSAGE|HINT|DETAIL)\s*=\s*(''|format\(\s*''(\s*,\s*current_user)*\s*\))"
_DO_STEP = re.compile(
    r"^(BEGIN|END(\s+IF)?|ELSE|CREATE\s+ROLE\s+[\w{}]+\s+NOLOGIN(\s+NO(INHERIT|SUPERUSER|CREATEDB|CREATEROLE|REPLICATION|BYPASSRLS))*"
    r"|GRANT\s+[\w{}]+\s+TO\s+CURRENT_USER(\s+WITH\s+INHERIT\s+FALSE\s*,\s*SET\s+TRUE)?"
    r"(\s+GRANTED\s+BY\s+CURRENT_USER)?"
    r"|RAISE\s+EXCEPTION\s+''"
    r"|RAISE\s+EXCEPTION\s+USING\s+" + _RAISE_PART + r"(\s*,\s*" + _RAISE_PART + r")*)?$",
    re.IGNORECASE,
)
_EXECUTE_ATTRS = {"execute", "exec_driver_sql"}
_OBJECT_DDL_ATTRS = {"create", "drop", "create_all", "drop_all"}
_TRUSTED_ROOTS = {"sqlalchemy", "alembic", *sys.stdlib_module_names}
# op.<name> -> index of the table argument, for constraints that are expand on a new table.
_CONSTRAINT_OPS = {
    "create_foreign_key": 1,
    "create_check_constraint": 1,
    "create_unique_constraint": 1,
    "create_primary_key": 1,
}
_NEUTRAL_OPS = {"get_bind", "get_context", "f", "inline_literal"}
_FOREIGN_KEYS = {"ForeignKey", "ForeignKeyConstraint"}
# Methods that only read or build values; any other call on a local object (an ORM
# session, a table) may write, so it makes the migration contract.
_READ_METHODS = {
    "all", "append", "bindparams", "first", "fetchall", "fetchone", "format", "get", "items",
    "join", "keys", "lower", "mappings", "one", "scalar", "scalar_one", "scalar_one_or_none",
    "scalars", "split", "strip", "upper", "values",
}  # fmt: skip


def _sql_statements(sql: str) -> list[str]:
    """Split a SQL literal into statements, read by `_plain_sql`."""
    return [part.strip() for part in _plain_sql(sql).split(";") if part.strip()]


class _Classifier:
    """Walks upgrade() in execution order, following calls to functions in the file."""

    def __init__(self, tree: ast.Module) -> None:
        self.funcs: dict[str, ast.FunctionDef] = {}
        self.consts: dict[str, list[str]] = {}
        self.foreign: set[str] = set()
        self.modules: set[str] = set()  # names bound by a trusted import
        self.ops: set[str] = {"op"}  # alembic's op, under any alias
        for node in tree.body:
            if isinstance(node, ast.FunctionDef):
                self.funcs[node.name] = node
            elif isinstance(node, ast.Import | ast.ImportFrom):
                module = getattr(node, "module", None)
                for alias in node.names:
                    root = (module or alias.name).split(".")[0]
                    bound = (alias.asname or alias.name).split(".")[0]
                    if root not in _TRUSTED_ROOTS or (
                        isinstance(node, ast.ImportFrom) and node.level
                    ):
                        self.foreign.add(bound)
                    elif module == "alembic" and alias.name == "op":
                        self.ops.add(bound)
                    else:
                        self.modules.add(bound)
            elif isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
                target = node.targets[0] if isinstance(node, ast.Assign) else node.target
                values = self._literal_strings(node.value)
                if isinstance(target, ast.Name) and values is not None:
                    self.consts[target.id] = values
        self.new_tables: set[str] = set()
        # Schemas, functions, views and sequences this file creates.
        self.new_schemas: set[str] = set()
        self.new_objects: set[str] = set()
        self.locked = False
        # For the INSERT of literal values into a plain table, judged once the whole upgrade
        # is read: the tables made by CREATE TABLE with plain columns only, every statement
        # run, whether some SQL could not be read, and the tables Alembic helpers name (or
        # whether one may name any).
        self.plain_tables: set[str] = set()
        self.inserts: list[tuple[ast.AST, str]] = []
        self.statements: list[str] = []
        self.opaque = False
        self.helper_tables: set[str] = set()
        self.helper_any = False
        self.reasons: list[tuple[int, str]] = []
        self.active: list[str] = []

    @staticmethod
    def _literal_strings(node: ast.expr) -> list[str] | None:
        try:
            value = ast.literal_eval(node)
        except (ValueError, SyntaxError):
            return None
        if isinstance(value, str):
            return [value]
        if isinstance(value, tuple | list) and all(isinstance(v, str) for v in value):  # pyright: ignore[reportUnknownVariableType]
            return list(value)  # pyright: ignore[reportUnknownArgumentType]
        return None

    def _resolve(self, node: ast.expr | None, env: dict[str, list[str]]) -> list[str] | None:
        """Every string `node` can be, or None when it is not a literal."""
        if node is None:
            return None
        if isinstance(node, ast.Name):
            return env.get(node.id, self.consts.get(node.id))
        if isinstance(node, ast.Call) and len(node.args) == 1:
            callee = node.func.attr if isinstance(node.func, ast.Attribute) else None
            if callee == "text" or (isinstance(node.func, ast.Name) and node.func.id == "text"):
                return self._resolve(node.args[0], env)
        if isinstance(node, ast.JoinedStr):
            return self._resolve_fstring(node, env)
        return self._literal_strings(node)

    def _resolve_fstring(self, node: ast.JoinedStr, env: dict[str, list[str]]) -> list[str] | None:
        """An f-string whose holes are plain names: each name is its known values, or `{name}`
        when it is not known (a role name built from the configured prefix). Anything else in
        a hole makes the string a non-literal. A name has one value in every hole of the string,
        so a name used in many holes does not multiply the strings."""
        values: dict[str, list[str]] = {}
        pieces: list[tuple[str, str]] = []  # (text, "") or ("", the name in a hole)
        for part in node.values:
            if isinstance(part, ast.Constant) and isinstance(part.value, str):
                pieces.append((part.value, ""))
                continue
            if not (
                isinstance(part, ast.FormattedValue)
                and isinstance(part.value, ast.Name)
                and part.conversion == -1
                and part.format_spec is None
            ):
                return None
            name = part.value.id
            values.setdefault(name, self._resolve(part.value, env) or ["{" + name + "}"])
            pieces.append(("", name))
        choices: list[dict[str, str]] = [{}]
        for name, options in values.items():
            choices = [{**choice, name: option} for choice in choices for option in options]
        return [
            "".join(choice[name] if name else text for text, name in pieces) for choice in choices
        ]

    def run(self, tree: ast.Module) -> list[tuple[int, str]]:
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name == "upgrade":
                self._visit_all(node.body, {})
        for node, table in self.inserts:
            if not self._insert_runs_nothing(table):
                self._bad(node, _INSERT_NOT_LITERAL)
        return self.reasons

    def _insert_runs_nothing(self, table: str) -> bool:
        """The table is the file's plain table and nothing else in the file names it but the
        statements that leave an INSERT nothing to run."""
        if self.opaque or self.helper_any or table in self.helper_tables:
            return False
        name = re.escape(table.split(".")[-1])
        named = re.compile(rf'(?<![\w$"]){name}(?![\w$"])|"{name}"', re.IGNORECASE)
        return all(_names_only(s, table) for s in self.statements if named.search(s))

    def _visit_all(self, nodes: list[ast.stmt], env: dict[str, list[str]]) -> None:
        for node in nodes:
            self._visit(node, env)

    def _visit(self, node: ast.AST, env: dict[str, list[str]]) -> None:
        if isinstance(node, ast.FunctionDef):
            self.funcs[node.name] = node  # a helper defined inside upgrade()
            return
        if isinstance(node, ast.Call):
            for child in ast.iter_child_nodes(node):
                self._visit(child, env)
            self._call(node, env)
            return
        if isinstance(node, ast.For):
            self._visit(node.iter, env)
            values = self._resolve(node.iter, env)
            if isinstance(node.target, ast.Name):
                if values is None:
                    env.pop(node.target.id, None)
                else:
                    env[node.target.id] = values
            self._visit_all(node.body + node.orelse, env)
            return
        for child in ast.iter_child_nodes(node):
            self._visit(child, env)
        if isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
            target = node.targets[0] if isinstance(node, ast.Assign) else node.target
            if isinstance(target, ast.Name):
                values = self._resolve(node.value, env)
                if values is None:
                    env.pop(target.id, None)
                else:
                    env[target.id] = values

    def _bad(self, node: ast.AST, why: str) -> None:
        self.reasons.append((getattr(node, "lineno", 1), why))

    def _call(self, node: ast.Call, env: dict[str, list[str]]) -> None:
        func = node.func
        if isinstance(func, ast.Attribute):
            if func.attr in _EXECUTE_ATTRS:
                self._execute(node, env)
            elif isinstance(func.value, ast.Name) and func.value.id in self.ops:
                self._op(func.attr, node, env)
            elif func.attr in _OBJECT_DDL_ATTRS:
                self._bad(node, f"`.{func.attr}()` changes the schema")
            else:
                root = func
                while isinstance(root, ast.Attribute):
                    root = root.value  # pyright: ignore[reportAssignmentType]
                if isinstance(root, ast.Name) and root.id in self.foreign:
                    self._bad(node, f"calls into `{root.id}`, which this file does not define")
                elif not (
                    func.attr in _READ_METHODS
                    or (isinstance(root, ast.Name) and root.id in self.modules)
                    or (isinstance(root, ast.Constant) and isinstance(root.value, str))
                ):
                    self._bad(node, f"calls `.{func.attr}()`, which may write")
        elif isinstance(func, ast.Name):
            if func.id in self.funcs and func.id not in self.active:
                self._inline(self.funcs[func.id], node, env)
            elif func.id in self.foreign:
                self._bad(node, f"calls `{func.id}`, which this file does not define")

    def _inline(self, func: ast.FunctionDef, call: ast.Call, env: dict[str, list[str]]) -> None:
        local: dict[str, list[str]] = {}
        for param, arg in zip(func.args.args, call.args, strict=False):
            values = self._resolve(arg, env)
            if values is not None:
                local[param.arg] = values
        self.active.append(func.name)
        self._visit_all(func.body, local)
        self.active.pop()

    def _arg(self, node: ast.Call, index: int, keyword: str) -> ast.expr | None:
        if len(node.args) > index:
            return node.args[index]
        return next((k.value for k in node.keywords if k.arg == keyword), None)

    def _table(
        self, node: ast.Call, index: int, keyword: str, env: dict[str, list[str]]
    ) -> str | None:
        """The table an op names, qualified by its `schema=` (public when it gives none). The
        name is kept as given: SQLAlchemy quotes one that is not all lower case."""
        names = self._resolve(self._arg(node, index, keyword), env)
        if not names or len(names) != 1:
            return None
        schema = self._resolve(
            next((k.value for k in node.keywords if k.arg == "schema"), None), env
        )
        named = f'"{schema[0]}"' if schema and len(schema) == 1 else None
        return _relation_key(f'"{names[0]}"', named)

    def _op(self, name: str, node: ast.Call, env: dict[str, list[str]]) -> None:
        if name in _NEUTRAL_OPS:
            return
        named = [self._table(node, i, k, env) for i, k in _HELPER_TABLES.get(name, ())]
        self.helper_any |= name not in _HELPER_TABLES or None in named
        self.helper_tables.update(t for t in named if t is not None)
        if name == "create_table":
            # Only an unconditional creation makes the table the file's own: with
            # `if_not_exists` (or keywords the lint cannot read) it may be one that exists.
            created = self._table(node, 0, "table_name", env)
            if created is not None and self._unconditional(node):
                self.new_tables.add(created)
            self._foreign_keys(node, env)
        elif name == "add_column":
            self._add_column(node, env)
        elif name == "create_index":
            table = self._table(node, 1, "table_name", env)
            if table not in self.new_tables:
                if not self._true(node, "postgresql_concurrently"):
                    self._bad(node, "op.create_index on an existing table without concurrently")
                if self._true(node, "unique"):
                    self._bad(node, "a unique index on an existing table rejects old writes")
        elif name in _CONSTRAINT_OPS:
            table = self._table(node, _CONSTRAINT_OPS[name], "source_table", env)
            if table not in self.new_tables:
                self._bad(node, f"op.{name} on a table this file did not create")
            if name == "create_foreign_key":
                referent = self._table(node, 2, "referent_table", env)
                self._lock_referent(node, referent)
        else:
            self._bad(node, f"op.{name} is not an additive change")

    @staticmethod
    def _unconditional(node: ast.Call) -> bool:
        """No `**kwargs`, and `if_not_exists` absent or a literal False."""
        return all(
            k.arg is not None
            and (
                k.arg != "if_not_exists"
                or (isinstance(k.value, ast.Constant) and k.value.value is False)
            )
            for k in node.keywords
        )

    @staticmethod
    def _true(node: ast.Call, keyword: str) -> bool:
        return any(
            k.arg == keyword and isinstance(k.value, ast.Constant) and k.value.value is True
            for k in node.keywords
        )

    def _lock_referent(self, node: ast.AST, referent: str | None) -> None:
        """A foreign key locks the table it references (SHARE ROW EXCLUSIVE)."""
        if referent not in self.new_tables and not self.locked:
            self._bad(node, "a foreign key to an existing table before SET LOCAL lock_timeout")

    def _foreign_keys(self, node: ast.Call, env: dict[str, list[str]]) -> None:
        for call in ast.walk(node):
            if not isinstance(call, ast.Call):
                continue
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name not in _FOREIGN_KEYS:
                continue
            index, keyword = (0, "column") if name == "ForeignKey" else (1, "refcolumns")
            targets = self._resolve(self._arg(call, index, keyword), env) or [""]
            for target in targets:
                parts = target.split(".")
                self._lock_referent(
                    call, _relation_key(".".join(parts[:-1])) if len(parts) > 1 else None
                )

    def _add_column(self, node: ast.Call, env: dict[str, list[str]]) -> None:
        table = self._table(node, 0, "table_name", env)
        self._foreign_keys(node, env)
        if table in self.new_tables:
            return
        column = self._arg(node, 1, "column")
        if not self.locked:
            self._bad(node, "op.add_column touches an existing table before SET LOCAL lock_timeout")
        if not isinstance(column, ast.Call):
            self._bad(node, "op.add_column with a column that is not written inline")
            return
        keywords = {k.arg: k.value for k in column.keywords}
        nullable = keywords.get("nullable")
        not_null = nullable is not None and not (
            isinstance(nullable, ast.Constant) and nullable.value is True
        )
        primary = keywords.get("primary_key")
        not_null = not_null or (
            nullable is None and isinstance(primary, ast.Constant) and primary.value is True
        )
        if not_null and "server_default" not in keywords:
            self._bad(node, "op.add_column adds a NOT NULL column without a server_default")

    def _execute(self, node: ast.Call, env: dict[str, list[str]]) -> None:
        statements = self._resolve(self._arg(node, 0, "statement"), env)
        if statements is None:
            self.opaque = True
            self._bad(node, "execute runs SQL that is not a literal")
            return
        for sql in statements:
            if (block := _DO_BLOCK.match(sql)) is not None:
                if not self._role_only(block.group("body")):
                    self._bad(node, "a DO block does more than create or check a NOLOGIN role")
                continue
            for statement in _sql_statements(sql):
                self._statement(node, statement)

    def _made_here(self) -> set[str]:
        """The objects (in SQL or by `op.create_table`), schemas and every-object-in-schema
        targets this file created."""
        return (
            self.new_objects
            | self.new_tables
            | {"SCHEMA " + s for s in self.new_schemas}
            | {"ALL IN " + s for s in self.new_schemas}
        )

    @staticmethod
    def _role_only(body: str) -> bool:
        # The steps are read with every literal blanked, so a message may say anything.
        plain = " ".join(_plain_sql(body).split())
        if any(_normal(m.group(0)) not in _DO_CONDITIONS for m in _DO_IF.finditer(plain)):
            return False
        steps = (" ".join(step.split()) for step in _DO_IF.sub(" ", plain).split(";"))
        return all(_DO_STEP.match(re.sub(r"^BEGIN\s*", "", step, flags=re.I)) for step in steps)

    def _statement(self, node: ast.Call, statement: str) -> None:
        self.statements.append(statement)
        if (odd := _odd_spelling(statement)) is not None:
            # It may name a table of the file's, or one the file did not create: no INSERT is
            # exempt, and the statement is not additive.
            self.opaque = True
            self._bad(node, f"names something in a spelling the lint does not read exactly: {odd}")
            return
        if _LOCK_TIMEOUT.match(statement):
            self.locked = True
        elif (schema := _CREATE_SCHEMA.match(statement)) is not None:
            self.new_schemas.add(_unquote(schema.group("name")))
        elif (made := _CREATE_OBJECT.match(statement)) is not None and (
            made.group("kind").upper() in {"TABLE", "SEQUENCE"}
            or _PLAIN_EXPAND_SQL.match(statement)
        ):
            kind = made.group("kind").upper()
            name = statement[made.start("name") :] if kind == "FUNCTION" else made.group("name")
            # Only a plain CREATE makes an object; a replacement may take over one that exists.
            if not _OR_REPLACE.match(statement):
                self.new_objects.add(_object_key(kind, name))
            if kind == "TABLE":
                self.new_tables.add(_relation_key(made.group("name")))
                if _plain_table(statement) == _relation_key(made.group("name")):
                    self.plain_tables.add(_relation_key(made.group("name")))
                for ref in _NEW_TABLE_REFERENCES.finditer(statement):
                    self._lock_referent(
                        node, _relation_key(ref.group("table"), ref.group("schema"))
                    )
        elif _PLAIN_EXPAND_SQL.match(statement):
            got = _privilege_triples(statement) if statement.upper().startswith("GRANT") else None
            if got is not None and {o for o, _, _ in got[1]} - self._made_here():
                self._bad(node, "GRANT on an object this file did not create")
        elif (owner := _OWNER_TO.match(statement)) is not None:
            if _object_key(owner.group("kind"), owner.group("name")) not in self._made_here():
                self._bad(node, "OWNER TO on an object this file did not create")
        elif (got := _privilege_triples(statement)) is not None and got[0] == "REVOKE":
            if {o for o, _, _ in got[1]} - self._made_here():
                self._bad(node, "REVOKE on an object this file did not create")
        elif (index := _INDEX_SQL.match(statement)) or _BEHAVIOUR_SQL.match(statement):
            on = _ON_TABLE.search(statement)
            if (
                on is not None
                and _relation_key(on.group("table"), on.group("schema")) in self.new_tables
            ):
                return
            if index is None:
                self._bad(node, "a trigger or policy on an existing table changes old code")
            elif index.group("unique"):
                self._bad(node, "a unique index on an existing table rejects old writes")
            elif "CONCURRENTLY" not in statement.upper():
                self._bad(node, "CREATE INDEX on an existing table without CONCURRENTLY")
        elif (insert := _INSERT_INTO.match(statement)) is not None:
            table = _relation_key(insert.group("table"), insert.group("schema"))
            if _INSERT_VALUES.fullmatch(statement) and table in self.plain_tables:
                self.inserts.append((node, table))
            else:
                self._bad(node, _INSERT_NOT_LITERAL)
        elif _normal(statement) == _OWN_GRANT_LOOKUP:
            pass
        elif not (
            (m := _ENABLE_RLS.match(statement))
            and _relation_key(m.group("table"), m.group("schema")) in self.new_tables
        ):
            self._bad(node, f"execute runs `{statement[:40]}`, which is not additive")


_INSERT_NOT_LITERAL = "an INSERT that is not literal values into a plain table this file created"


def _plain_table(statement: str) -> str | None:
    """The table a plain CREATE TABLE makes, whose body is only columns of built-in types, NOT
    NULL and keys: no default, check, generated column or reference that an INSERT would run
    or read. None for any other statement."""
    made = _CREATE_OBJECT.match(statement)
    if made is None or made.group("kind").upper() != "TABLE" or _OR_REPLACE.match(statement):
        return None
    if re.match(r"\s*CREATE\s+UNLOGGED\b", statement, re.IGNORECASE):
        return None
    start, end = statement.find("(", made.end()), statement.rfind(")")
    if start < 0 or end < start or statement[made.end() : start].strip():
        return None
    if statement[end + 1 :].strip():
        return None
    parts: list[str] = [""]
    depth = 0
    for char in statement[start + 1 : end]:
        depth += (char == "(") - (char == ")")
        if char == "," and depth == 0:
            parts.append("")
        else:
            parts[-1] += char
    if all(_PLAIN_COLUMN.fullmatch(part) or _PLAIN_KEY.fullmatch(part) for part in parts):
        return _relation_key(made.group("name"))
    return None


def _names_only(statement: str, table: str) -> bool:
    """A statement that names `table` and leaves an INSERT into it nothing to run: its plain
    CREATE TABLE, the INSERT of literal values, row security on, a new owner, a policy whose
    checks are constants, a grant or revoke, or a drop."""
    if _plain_table(statement) == table:
        return True
    for form in (_INSERT_VALUES, _RLS_OR_OWNER, _CONSTANT_POLICY):
        if (m := form.fullmatch(statement)) is not None:
            return _relation_key(m.group("table"), m.group("schema")) == table
    return _DROP_TABLE.fullmatch(statement) is not None or _privilege_triples(statement) is not None


def contract_reasons(tree: ast.Module) -> list[tuple[int, str]]:
    """(line, why) for each statement in upgrade() that is not expand-safe."""
    return _Classifier(tree).run(tree)


def schema_class(tree: ast.Module) -> str:
    """`expand` when upgrade() only adds (safe beside old and new code), else `contract`."""
    return "contract" if contract_reasons(tree) else "expand"


def _schema_findings(
    path: Path, tree: ast.Module, docstring_node: ast.Constant | None, docstring: str | None
) -> list[Finding]:
    file = str(path)
    first = docstring_node.lineno if docstring_node is not None else 1
    markers: list[tuple[int, str]] = []
    if docstring_node is not None and docstring is not None:
        markers = _find_markers(docstring_node, docstring, _SCHEMA_RE)
    if not markers:
        numbered = _NUMBERED_RE.match(path.name)
        if numbered and int(numbered.group(1)) >= _SCHEMA_FROM:
            return [
                Finding(
                    file,
                    first,
                    "migrations/missing-schema",
                    "no `schema: expand|contract` marker found in the module docstring",
                )
            ]
        return []
    if len(markers) > 1:
        return [
            Finding(file, line, "migrations/duplicate-schema", "more than one `schema:` marker")
            for line, _ in markers
        ]
    line, value = markers[0]
    if value not in _VALID_SCHEMA_VALUES:
        return [
            Finding(
                file, line, "migrations/invalid-schema", f"`schema: {value}` is not expand|contract"
            )
        ]
    if value == "contract":
        return []
    return [
        Finding(file, at, "migrations/expand-not-expand", f"declares `schema: expand` but {why}")
        for at, why in contract_reasons(tree)
    ]


def classify_file(path: Path) -> str:
    """`expand` or `contract` for a migration file; an unreadable one is `contract`."""
    try:
        return schema_class(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
    except (OSError, SyntaxError):
        return "contract"


def lint_file(path: Path) -> list[Finding]:
    source_path = str(path)
    try:
        source = path.read_text(encoding="utf-8")
    except OSError:
        return []
    try:
        tree = ast.parse(source, filename=source_path)
    except SyntaxError as e:
        return [
            Finding(
                file=source_path,
                line=e.lineno or 0,
                rule="syntax-error",
                message=str(e),
            )
        ]

    findings: list[Finding] = []

    docstring_node = tree.body[0] if tree.body and isinstance(tree.body[0], ast.Expr) else None
    docstring_value = (
        docstring_node.value
        if docstring_node is not None and isinstance(docstring_node.value, ast.Constant)
        else None
    )
    docstring: str | None = None
    if docstring_value is not None and isinstance(docstring_value.value, str):
        docstring = docstring_value.value

    markers: list[tuple[int, str]] = []
    if docstring is not None and docstring_value is not None:
        markers = _find_markers(docstring_value, docstring)

    marker_value: str | None = None
    if not markers:
        findings.append(
            Finding(
                file=source_path,
                line=docstring_value.lineno if docstring_value is not None else 1,
                rule="migrations/missing-marker",
                message=(
                    "no `downgrade: safe|destructive|unsupported` marker found "
                    "in the module docstring"
                ),
            )
        )
    elif len(markers) > 1:
        for line, _value in markers:
            findings.append(
                Finding(
                    file=source_path,
                    line=line,
                    rule="migrations/duplicate-marker",
                    message="more than one `downgrade:` marker line found",
                )
            )
    else:
        line, value = markers[0]
        if value not in _VALID_MARKER_VALUES:
            findings.append(
                Finding(
                    file=source_path,
                    line=line,
                    rule="migrations/invalid-marker",
                    message=f"`downgrade: {value}` is not one of safe|destructive|unsupported",
                )
            )
        else:
            marker_value = value

    downgrade_func: ast.FunctionDef | None = None
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "downgrade":
            downgrade_func = node
            break

    if downgrade_func is None:
        findings.append(
            Finding(
                file=source_path,
                line=1,
                rule="migrations/missing-downgrade",
                message="no module-level `def downgrade` found",
            )
        )
    elif marker_value is not None:
        shape = _classify_downgrade_body(downgrade_func)
        if marker_value == "unsupported" and shape != "raises":
            findings.append(
                Finding(
                    file=source_path,
                    line=downgrade_func.lineno,
                    rule="migrations/marker-body-mismatch",
                    message=(
                        f"marker declares `unsupported` but downgrade() does not solely "
                        f"raise NotImplementedError (body is {shape})"
                    ),
                )
            )
        elif marker_value == "safe" and shape == "trivial" and _is_merge_revision(tree):
            pass  # a merge revision's no-op downgrade is a real reversal
        elif marker_value in {"safe", "destructive"} and shape != "real":
            findings.append(
                Finding(
                    file=source_path,
                    line=downgrade_func.lineno,
                    rule="migrations/marker-body-mismatch",
                    message=(
                        f"marker declares `{marker_value}` but downgrade() body is {shape}, "
                        f"not a real reversal"
                    ),
                )
            )

    findings.extend(_schema_findings(path, tree, docstring_value, docstring))
    return findings


def lint_tree(root: Path) -> list[Finding]:
    findings: list[Finding] = []
    for py in sorted(root.glob("*.py")):
        findings.extend(lint_file(py))
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Lint Alembic migrations for downgrade-safety markers.",
    )
    parser.add_argument(
        "path",
        nargs="?",
        default="packages/core/alembic/versions",
        help="Root directory to walk (default: packages/core/alembic/versions).",
    )
    parser.add_argument(
        "--classify",
        nargs="+",
        metavar="FILE",
        help="Print `file: expand|contract` for each migration file and exit.",
    )
    args = parser.parse_args(argv)
    if args.classify:
        for name in args.classify:
            print(f"{name}: {classify_file(Path(name))}")
        return 0
    findings = lint_tree(Path(args.path))
    for f in findings:
        print(f.format(), file=sys.stderr)
    if findings:
        print(f"\n{len(findings)} failing finding(s)", file=sys.stderr)
        print(
            "Fix: set the docstring `downgrade:` and `schema:` lines to the true value. "
            'Read: CLAUDE.md "Migrations" item 2, CONTRIBUTING.md "Migrations".',
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
