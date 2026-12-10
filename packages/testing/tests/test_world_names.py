"""The test world's names are all made up.

The test world is written in a public repository, so every role, group, room, organisation,
person, source and domain it names comes from one made-up set,
`daimon.testing.world.names.MADE_UP`, and a name outside it in any field read here fails.
Role and room names are often ordinary words, so a list of names to refuse cannot find them;
this is a list of names to allow, and adding a name to it is a reviewed edit.

What is read:

- the world's data (`WORLD`): its three display names, its role names, each person's login,
  `with_person`, each room's name and readers, and each group's name, roles and people;
- the world's workspace file (`WORLD.file`), and any workspace file written as YAML in a
  string: `staff`; each group's name and its `roles`, `people` and `except`; a team-room
  line's `room` and `by`; the lists under `sealed_rooms` and `closed_rooms`; each shared
  account's `account` and `used_by`; the `person` and `room` of `source_exceptions` and
  `tests` lines; each source and tool-family line's `kind`, `key`, `connection` and the
  groups it names (`LINE_GROUPS`); and `domains`;
- in every module under `daimon/testing/world` and `daimon/testing/demo`, each dict literal's
  string under a key in `NAME_KEYS` (and a team-room line's `by`), the string literals in a
  list under a key in `LIST_KEYS`, and each literal `name=` or `handle=` given to a call in
  `NAMED_CALLS`;
- the demo's scripts (the conversation and the copy's proof): each turn's person, each
  receipt check's item owners, and each place unless it is the person's own direct chat
  (`OWN_DM`); and the workspace files beside them, as a workspace file is read above.

Not read, because they name nothing: ids and keys (the guild, the Slack team, the workspace
key and the file's `workspace`, Discord user and role ids, room keys), the closed sets (`origin`, the unlisted
populations), numbers, and the reasons a line gives (`why`), which are prose.
"""

import ast
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import cast

import daimon.testing.demo
import daimon.testing.world
import yaml
from daimon.testing.demo import (
    DEFAULT_SCRIPT,
    OWN_DM,
    PROOF_SCRIPT,
    Absent,
    ReceiptCheck,
    Script,
    Step,
    Turn,
)
from daimon.testing.world import WORLD, WorldData, world_file
from daimon.testing.world.names import MADE_UP

WORLD_DIR = Path(daimon.testing.world.__file__).resolve().parent
DEMO_DIR = Path(daimon.testing.demo.__file__).resolve().parent
#: How many distinct names the world writes: the collector must find at least these.
WORLD_SIZE = 45

#: The fields of a source or tool-family line that name a group.
LINE_GROUPS = ("users", "readers", "writers", "admins", "default_holder", "public_to")
#: A dict key whose literal value is one name.
NAME_KEYS = {"room", "person", "account", "staff", "kind", "key", "connection", *LINE_GROUPS}
#: A dict key whose literal value is a list of names.
LIST_KEYS = {"roles", "people", "inside", "own", "name_contains", "shared_accounts", "used_by"}
LIST_KEYS |= {"except", "domains"}
#: Calls whose literal `name=` (or a person's `handle=`) names a room, group or person.
NAMED_CALLS = {"publish_room", "publish_group", "GroupHolders", "RoomRef", "PersonFacts"}
NAMED_KWARGS = {"name", "handle"}


def _name(value: str) -> str:
    """A name as the allowlist holds it: a room's `#`, and an address's domain (example.com only) dropped."""
    value = value.removeprefix("#")
    local, at, domain = value.partition("@")
    return local if at and domain == "example.com" else value


def _items(value: object) -> list[object]:
    """A list's or tuple's items, and nothing for any other value."""
    return list(value) if isinstance(value, list | tuple) else []


def _lines(value: object) -> list[Mapping[str, object]]:
    """The mappings in a list of lines."""
    return [line for line in _items(value) if isinstance(line, Mapping)]


def _fields(line: Mapping[str, object], *keys: str) -> Iterator[str]:
    yield from (str(line[k]) for k in keys if k in line)


def _group_names(doc: Mapping[str, object]) -> Iterator[str]:
    groups = doc.get("groups")
    if not isinstance(groups, Mapping):
        return
    for group, body in groups.items():
        yield str(group)
        if isinstance(body, Mapping):
            for key in ("roles", "people", "except"):
                yield from (str(x) for x in _items(body.get(key)))


def _room_names(doc: Mapping[str, object]) -> Iterator[str]:
    for line in _lines(doc.get("team_rooms")):
        yield from _fields(line, "room", "by")
    for key in ("sealed_rooms", "closed_rooms"):
        body = doc.get(key)
        if isinstance(body, Mapping):
            for names in body.values():
                yield from (str(x) for x in _items(names))


def _line_groups(line: Mapping[str, object]) -> list[str]:
    """The keys of a line that name one group; `readers` is a family's labels, read below."""
    return [key for key in LINE_GROUPS if not isinstance(line.get(key), Mapping)]


def _labels(readers: object) -> Iterator[str]:
    """A family's labels, each with the groups that read it."""
    if not isinstance(readers, Mapping):
        return
    for label, body in cast(Mapping[str, object], readers).items():
        yield label
        if isinstance(body, Mapping):
            groups = cast(Mapping[str, object], body).get("groups")
            yield from (str(group) for group in _items(groups))


def _names_in_file(doc: Mapping[str, object]) -> Iterator[str]:
    """Every name a workspace file writes: its staff group, groups and what they list, the
    rooms its lines name, shared accounts and their people, people and rooms in its exception
    and test lines, its source and family lines' kinds, keys, connections and groups, and its
    domains."""
    if isinstance(doc.get("staff"), str):
        yield str(doc["staff"])
    yield from _group_names(doc)
    yield from _room_names(doc)
    for account in _items(doc.get("shared_accounts")):
        if isinstance(account, Mapping):
            yield from _fields(account, "account")
            yield from (str(u) for u in _items(account.get("used_by")))
        else:
            yield str(account)
    for key in ("source_exceptions", "tests"):
        for line in _lines(doc.get(key)):
            yield from _fields(line, "person", "room")
    for line in [*_lines(doc.get("sources")), *_lines(doc.get("tool_families"))]:
        yield from _fields(line, "kind", "key", "connection", *_line_groups(line))
        yield from _labels(line.get("readers"))
    yield from (str(domain) for domain in _items(doc.get("domains")))


def _yaml_file(text: str) -> Mapping[str, object] | None:
    if "workspace:" not in text or "\n" not in text:
        return None
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    return doc if isinstance(doc, dict) and "workspace" in doc else None


def _literal_names(node: ast.AST) -> Iterator[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        yield node.value
    elif isinstance(node, ast.List | ast.Tuple | ast.Set):
        for e in node.elts:
            if isinstance(e, ast.Constant) and isinstance(e.value, str):
                yield e.value


def _dict_names(node: ast.Dict) -> Iterator[tuple[str, int]]:
    keys = {k.value for k in node.keys if isinstance(k, ast.Constant) and isinstance(k.value, str)}
    for k, v in zip(node.keys, node.values, strict=True):
        if not (isinstance(k, ast.Constant) and isinstance(k.value, str)):
            continue
        one = k.value in NAME_KEYS or (
            k.value == "by" and "room" in keys
        )  # a team-room line's authoriser
        if one and isinstance(v, ast.Constant) and isinstance(v.value, str):
            yield v.value, v.lineno
        elif k.value in LIST_KEYS:
            yield from ((n, v.lineno) for n in _literal_names(v))


def _call_names(node: ast.Call) -> Iterator[tuple[str, int]]:
    fn = node.func
    called = fn.attr if isinstance(fn, ast.Attribute) else fn.id if isinstance(fn, ast.Name) else ""
    if called in NAMED_CALLS:
        for kw in node.keywords:
            if kw.arg in NAMED_KWARGS:
                yield from ((n, kw.value.lineno) for n in _literal_names(kw.value))


def names_in_source(text: str) -> Iterator[tuple[str, int]]:
    """Every (name, line) a Python source writes into the test world."""
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            doc = _yaml_file(node.value)
            if doc is not None:
                yield from ((n, node.lineno) for n in _names_in_file(doc))
        elif isinstance(node, ast.Dict):
            yield from _dict_names(node)
        elif isinstance(node, ast.Call):
            yield from _call_names(node)


def _names_in_data(world: WorldData) -> Iterator[tuple[str, str]]:
    """Every (name, field) the world's data holds."""
    for name in (world.discord_name, world.slack_name, world.web_name):
        yield name, "names"
    yield from ((role, "role_names") for role in world.role_names.values())
    for login, person in world.people.items():
        yield from ((n, "people") for n in (login, person.login))
    yield from ((login, "with_person") for login in world.with_person)
    for room in world.rooms.values():
        yield room.name, "rooms"
        yield from ((login, "rooms") for login in room.readers)
    for group, body in world.groups.items():
        yield from ((n, "groups") for n in (group, *body.roles, *body.people))


def collect(
    world: WorldData, scripts: Sequence[Path] = (DEFAULT_SCRIPT, PROOF_SCRIPT)
) -> dict[str, set[str]]:
    """name -> where it is written (a field of the data, the file, file:line, or a turn of one
    of the demo's scripts)."""
    found: dict[str, set[str]] = {}

    def add(name: str, where: str) -> None:
        found.setdefault(_name(name), set()).add(where)

    for name, field in _names_in_data(world):
        add(name, f"WORLD.{field}")
    for name in _names_in_file(world.file):
        add(name, "WORLD.file")
    for path in sorted([*WORLD_DIR.rglob("*.py"), *DEMO_DIR.rglob("*.py")]):
        rel = path.relative_to(WORLD_DIR.parent).as_posix()
        for name, line in names_in_source(path.read_text(encoding="utf-8")):
            add(name, f"{rel}:{line}")
    for folder in sorted({script.parent for script in scripts}):
        for path in sorted(folder.rglob("*.yaml")):
            for name in _names_in_file(yaml.safe_load(path.read_text(encoding="utf-8"))):
                add(name, path.relative_to(folder).as_posix())
    for script in scripts:
        for number, step in enumerate(Script.load(script).steps):
            for name in _names_in_step(step):
                add(name, f"{script.name} step {number}")
    return found


def _names_in_step(step: Step) -> Iterator[str]:
    """A turn's person and room (and those of each turn an `Absent` stands for), and a receipt
    check's room and item owners; an operator's command is read through the files it names."""
    match step:
        case Turn():
            yield step.person
            places = [step.place]
        case Absent():
            for turn in step.turns():
                yield from _names_in_step(turn)
            places = []
        case ReceiptCheck():
            yield from (item.owner for item in step.items if item.owner is not None)
            places = [step.place] if step.place is not None else []
        case _:
            places = []
    yield from (place for place in places if place != OWN_DM)


def _unknown(names: set[str]) -> set[str]:
    return {n for n in names if n not in MADE_UP and n.lower() not in MADE_UP}


def test_the_test_worlds_names_are_all_made_up() -> None:
    found = collect(WORLD)
    count = len(found)  # a count, so a failure prints no name
    assert count >= WORLD_SIZE, "the collector reads the test world"
    unknown = _unknown(set(found))
    # The message names where, never what: a real name must not reach a test log (so no assertion on `unknown`).
    where = sorted({x for n in unknown for x in found[n]})
    assert not where, (
        f"{len(unknown)} names outside the made-up set, written at {len(where)} places: {where} "
        "(write a made-up name, or add one to daimon/testing/world/names.py after review)"
    )


def test_the_check_finds_an_unknown_name_wherever_the_world_writes_one(tmp_path: Path) -> None:
    """The collector is not blind: an unknown room, role, person and group are caught in a
    YAML file, in a dict line, as a team-room line's authoriser, as a tool family's `users`, as
    a published room's `name=` and a person's `handle=`, in the world's data and file, as a
    turn's person and place and a receipt check's owner and place in the demo's script, and as
    a group, a person, a label and its reader in a workspace file beside the script; a `by`
    that is not a team room's authoriser (an evidence dict) is not read as a name."""
    doc = _yaml_file(
        "workspace: discord:1\nrevision: 1\ngroups:\n  staff: {roles: [Planted Role]}\n"
        "team_rooms: [{room: planted-room, why: x, by: planted-author}]\n"
        "tool_families: [{key: notes, connection: notes-demo, users: planted-yaml-users}]\n"
    )
    assert doc is not None
    in_yaml = {"Planted Role", "planted-room", "planted-author", "planted-yaml-users"}
    assert in_yaml <= _unknown(set(_names_in_file(doc)))
    src = (
        'f = {"team_rooms": [{"room": "planted-room", "by": "planted-author"}],'
        ' "groups": {"s": {"roles": ["Planted Role"]}}}\n'
        'world.publish_room(k, [], name="planted-channel")\n'
        'PersonFacts(ref, origin, None, None, fresh, name="Planted Person", handle="planted-handle")\n'
        'evidence = {"by": "history"}\n'
        'family = {"key": "notes", "connection": "notes-demo", "users": "planted-literal-users"}\n'
    )
    names = {n for n, _ in names_in_source(src)}
    planted = {"planted-room", "planted-author", "Planted Role", "planted-channel"}
    planted |= {"Planted Person", "planted-handle", "planted-literal-users"}
    assert planted <= _unknown(names)
    assert "history" not in names
    alice = WORLD.people["alice"]
    world = replace(
        WORLD,
        discord_name="Planted Co",
        file=world_file(
            staff="planted-staff",
            tool_families=[{"key": "notes", "connection": "notes-demo", "users": "planted-users"}],
        ),
        people={**WORLD.people, "planted-login": replace(alice, login="planted-login")},
    )
    script = tmp_path / "script.json"
    script.write_text(
        '{"steps": [{"person": "planted-person", "place": "planted-place", "calls": '
        '[{"tool": "t", "receipt": "r"}]}, {"after": "r", "outcome": "nothing", '
        '"items": [{"owner": "planted-owner"}], "place": "planted-room-read-back"}]}'
    )
    (tmp_path / "files").mkdir()
    (tmp_path / "files" / "one.yaml").write_text(
        "workspace: discord:1\ngroups: {planted-file-group: {people: [planted-file-person]}}\n"
        "tool_families: [{key: notes, connection: notes-demo, readers: "
        "{planted-label: {groups: [planted-reader], why: x}}}]\n"
    )
    in_world = {"Planted Co", "planted-login", "planted-staff", "planted-users"}
    in_world |= {"planted-person", "planted-place", "planted-owner", "planted-room-read-back"}
    in_world |= {"planted-file-group", "planted-file-person", "planted-label", "planted-reader"}
    assert in_world <= _unknown(set(collect(world, [script])))
    assert _name("#general") == "general" and _name("carol@example.com") == "carol"
    assert _name("carol@example.org") == "carol@example.org"
