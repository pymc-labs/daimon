"""Read a daimon checkout into one graph: folders, files, classes, functions and what uses what.

Python is read with `ast`, the web app with the TypeScript compiler (web.cjs). A file belongs to
the concept its docstring names (`Concept: billing`), else its folder's, else the first
pattern in blueprint.toml that matches its path. Nothing is imported or run.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
import subprocess
import tomllib
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

HERE = Path(__file__).parent
CONFIG = "scripts/blueprint/blueprint.toml"
#: The parser is pinned here, so a change to the web app's own tooling cannot break the map.
TYPESCRIPT = "typescript@6.0.3"
#: Folders with this many files need a description.
DESCRIBED = 5

_SKIPPED = re.compile(r"(^|/)(tests|alembic|node_modules|\.[^/]+)/|^packages/testing/")
_TAG = re.compile(r"^[\s/*]*Concept:\s*([\w-]+)[\s/*]*$", re.M)
_DEFS = (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)

Node = dict[str, Any]
Definition = ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef


@dataclass
class Config:
    areas: list[dict[str, str]]
    concepts: dict[str, dict[str, Any]]
    #: (pattern, concept) in the order they are tried.
    rules: list[tuple[re.Pattern[str], str]]
    folders: dict[str, str]


@dataclass
class Graph:
    config: Config
    nodes: dict[str, Node] = field(default_factory=dict)
    links: set[tuple[str, str]] = field(default_factory=set)
    #: (file, message) for everything a person has to settle.
    problems: list[tuple[str, str]] = field(default_factory=list)


def load_config(text: str) -> Config:
    raw = tomllib.loads(text)
    areas: list[dict[str, str]] = []
    concepts: dict[str, dict[str, Any]] = {}
    for area_id, area in raw["areas"].items():
        areas.append({"id": area_id, "name": area["name"], "desc": area["desc"]})
        for concept_id, concept in area["concepts"].items():
            entry = {"id": concept_id, "area": area_id}
            concepts[concept_id] = entry | {
                key: concept[key] for key in ("name", "desc", "shared") if key in concept
            }
    rules = [(re.compile(p), concept) for concept, *patterns in raw["paths"] for p in patterns]
    return Config(areas, concepts, rules, raw.get("folders", {}))


def short_path(path: str) -> str:
    """The path the rules see: packages/adapters/slack/daimon/adapters/slack/app.py -> slack/app."""
    path = re.sub(r"(/__init__)?\.(py|tsx?)$", lambda match: "/" if match[1] else "", path)
    path = re.sub(r"^packages/adapters/(\w+)(/daimon/adapters/\w+)?", r"\1", path)
    path = re.sub(r"^packages/core(/daimon/core)?", "core", path)
    path = re.sub(r"^packages/(mux|door)/\w+", r"\1", path)
    path = re.sub(r"^apps/([\w-]+)/src/\w+", r"\1", path)
    path = re.sub(r"^web/src/", "web/", path)
    return re.sub(r"([a-z])([A-Z])", r"\1_\2", path).lower()


def _module_name(path: str) -> str:
    parts = path.removesuffix(".py").removesuffix("/__init__").split("/")
    for i, part in enumerate(parts):
        package = part in ("daimon", "mux", "daimon_door") and i >= 2
        if package or (i and parts[i - 1] == "src"):
            return ".".join(parts[i:])
    return ".".join(parts)


def first_sentence(doc: str | None) -> str:
    paragraph = " ".join(_TAG.sub("", doc or "").strip().split("\n\n")[0].split())
    match = re.match(r"(.{20,}?[.!?])(\s|$)", paragraph)
    return (match[1] if match else paragraph).replace("`", "")


def _digest(nodes: Iterable[ast.AST]) -> str:
    return hashlib.sha1("".join(ast.dump(node) for node in nodes).encode()).hexdigest()[:10]


def _is_docstring(node: ast.stmt) -> bool:
    return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)


def _is_stub(definition: Definition) -> bool:
    body = [node for node in definition.body if not _is_docstring(node)]
    if isinstance(definition, ast.ClassDef):
        if not body:
            return not definition.bases
        return all(isinstance(node, _DEFS) and _is_stub(node) for node in body)
    return all(
        isinstance(node, ast.Pass)
        or (isinstance(node, ast.Raise) and "NotImplementedError" in ast.dump(node))
        for node in body
    )


def is_planned(path: str, tree: ast.Module) -> bool:
    """A file agreed on before it is written: a docstring and empty definitions, or a tag alone."""
    doc = ast.get_docstring(tree)
    if path.endswith("/__init__.py") or not doc:
        return False
    body = [node for node in tree.body if not _is_docstring(node)]
    imports = [node for node in body if isinstance(node, (ast.Import, ast.ImportFrom))]
    stubs = [node for node in body if isinstance(node, _DEFS) and _is_stub(node)]
    return len(imports) + len(stubs) == len(body) and bool(stubs or _TAG.search(doc))


class _Python:
    """The Python half of the scan. Links follow imports and re-exports to the definition."""

    def __init__(self, root: Path, graph: Graph) -> None:
        self.nodes, self.links = graph.nodes, graph.links
        paths = sorted(
            path.relative_to(root).as_posix()
            for top in ("packages", "apps")
            for path in (root / top).rglob("*.py")
        )
        sources = {path: (root / path).read_text() for path in paths if not _SKIPPED.search(path)}
        self.trees = {path: ast.parse(source) for path, source in sources.items()}
        self.modules = {_module_name(path): path for path in self.trees}
        self.names: dict[str, dict[str, tuple[str, str | None]]] = {}
        self.owners: dict[ast.AST, str] = {}
        for path, source in sources.items():
            self._add_file(path, source)
        for path in self.trees:
            self.names[path] = self._imports(path)
        for path, tree in self.trees.items():
            self._link(tree, path, path, None)

    def _add_file(self, path: str, source: str) -> None:
        tree = self.trees[path]
        written = [0]  # nonblank lines above each line
        for line in source.split("\n"):
            written.append(written[-1] + bool(line.strip()))
        top = [node for node in tree.body if not isinstance(node, _DEFS)]
        self.nodes[path] = {
            "id": path,
            "parent": path.rpartition("/")[0],
            "name": path.rpartition("/")[2],
            "kind": "file",
            "line": 1,
            "desc": first_sentence(ast.get_docstring(tree)),
            "doc": ast.get_docstring(tree) or "",
            "loc": written[-1],
            "hash": _digest(node for node in top if not _is_docstring(node)),
            "planned": is_planned(path, tree),
        }
        self._add_definitions(path, path, tree.body, "", written)

    def _add_definitions(
        self, path: str, owner: str, body: list[Any], prefix: str, written: list[int]
    ) -> None:
        """Every class and function at any depth, each under the definition that holds it."""
        for node in body:
            if not isinstance(node, _DEFS):
                for name in ("body", "orelse", "finalbody", "handlers", "cases"):
                    if isinstance(nested := getattr(node, name, None), list):
                        self._add_definitions(path, owner, nested, prefix, written)
                continue
            node_id = f"{path}::{prefix}{node.name}"
            while node_id in self.nodes:  # overloads and conditional redefinitions
                node_id += "'"
            own: list[ast.AST] = [node]
            if isinstance(node, ast.ClassDef):
                members = [member for member in node.body if not isinstance(member, _DEFS)]
                own = [*members, *node.decorator_list, *node.bases]
            start = min([node.lineno, *(item.lineno for item in node.decorator_list)])
            self.nodes[node_id] = {
                "id": node_id,
                "parent": owner,
                "name": node.name,
                "kind": "class" if isinstance(node, ast.ClassDef) else "function",
                "line": node.lineno,
                "desc": first_sentence(ast.get_docstring(node)),
                "loc": written[node.end_lineno or node.lineno] - written[start - 1],
                "hash": _digest(own),
            }
            self.owners[node] = node_id
            self._add_definitions(path, node_id, node.body, f"{prefix}{node.name}.", written)

    def _imports(self, path: str) -> dict[str, tuple[str, str | None]]:
        """What each imported name means in one module: a file, and maybe a name in it."""
        module = _module_name(path)
        package = module if path.endswith("/__init__.py") else module.rpartition(".")[0]
        names: dict[str, tuple[str, str | None]] = {}
        for node in ast.walk(self.trees[path]):
            if isinstance(node, ast.Import):
                for item in node.names:
                    if item.asname and item.name in self.modules:
                        names[item.asname] = (self.modules[item.name], None)
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                if node.level:
                    above = package.split(".")
                    above = above[: len(above) - node.level + 1]
                    base = ".".join([*above, node.module] if node.module else above)
                for item in node.names:
                    if target := self.modules.get(f"{base}.{item.name}"):
                        names[item.asname or item.name] = (target, None)
                    elif base in self.modules:
                        names[item.asname or item.name] = (self.modules[base], item.name)
        return names

    def _resolve(self, path: str, name: str | None, hops: int = 6) -> str:
        if name and f"{path}::{name}" in self.nodes:
            return f"{path}::{name}"
        if name and hops and name in self.names.get(path, {}):
            return self._resolve(*self.names[path][name], hops - 1)
        return path

    def _link(self, node: ast.AST, path: str, owner: str, in_class: str | None) -> None:
        if isinstance(node, _DEFS):
            owner = self.owners.get(node, owner)
            in_class = owner if isinstance(node, ast.ClassDef) else in_class
        names, target = self.names[path], None
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            if node.id in names:
                target = self._resolve(*names[node.id])
            elif f"{path}::{node.id}" in self.nodes:
                target = f"{path}::{node.id}"
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            holder = node.value.id
            if holder in ("self", "cls") and in_class and f"{in_class}.{node.attr}" in self.nodes:
                target = f"{in_class}.{node.attr}"
            elif holder in names and names[holder][1] is None:
                target = self._resolve(names[holder][0], node.attr)
        if target and target not in (owner, path) and not owner.startswith(target + "."):
            self.links.add((owner, target))
        for child in ast.iter_child_nodes(node):
            self._link(child, path, owner, in_class)


def _scan_web(root: Path, graph: Graph) -> None:
    command = ["npx", "--yes", "--prefer-offline", "--package", TYPESCRIPT, "node"]
    output = subprocess.check_output([*command, str(HERE / "web.cjs"), str(root)], cwd=HERE)
    web = json.loads(output)
    for node in web["nodes"]:
        doc = node["doc"] if node["kind"] == "file" else node.pop("doc")
        graph.nodes[node["id"]] = node | {"desc": first_sentence(doc)}
    graph.links.update((user, used) for user, used in web["links"])


def _package_description(folder: Path) -> str:
    if (manifest := folder / "pyproject.toml").is_file():
        return tomllib.loads(manifest.read_text()).get("project", {}).get("description", "")
    return ""


def _add_folders(root: Path, graph: Graph) -> None:
    """Each folder, described by blueprint.toml, its `__init__.py` or its pyproject.toml."""
    files = [node for node in graph.nodes.values() if node["kind"] == "file"]
    inside = Counter(
        "/".join(parts[:depth])
        for parts in (node["id"].split("/") for node in files)
        for depth in range(1, len(parts))
    )
    children: dict[str, set[str]] = {folder: set() for folder in inside}
    for node_id in [*inside, *(node["id"] for node in files)]:
        if parent := node_id.rpartition("/")[0]:
            children[parent].add(node_id)
    for folder in sorted(inside):
        parent = folder.rpartition("/")[0]
        desc = (
            graph.config.folders.get(folder)
            or graph.nodes.get(folder + "/__init__.py", {}).get("desc")
            or first_sentence(_package_description(root / folder))
        )
        # packages/slack/daimon/adapters/slack is drawn as one folder, so it shares one text.
        if not desc and parent and len(children[parent]) == 1:
            desc = graph.nodes[parent]["desc"]
        graph.nodes[folder] = {
            "id": folder,
            "parent": parent or None,
            "name": folder.rpartition("/")[2],
            "kind": "folder",
            "desc": desc,
            "hash": "",
        }
        passes_through = len(children[folder]) == 1 and next(iter(children[folder])) in inside
        if not desc and inside[folder] >= DESCRIBED and not passes_through:
            init = folder + "/__init__.py"
            fix = (
                f"start {init} with a one-line docstring"
                if init in graph.nodes
                else f'add "{folder}" to [folders] in {CONFIG}'
            )
            problem = f"{folder} has no description: {fix}."
            graph.problems.append((init if init in graph.nodes else CONFIG, problem))
    for folder in graph.config.folders.keys() - inside.keys():
        graph.problems.append((CONFIG, f"[folders] describes {folder}, which is gone: remove it."))


def _new_place(path: str, unplaced: list[str], files: Iterable[str]) -> str:
    """The highest folder around a file that mostly has no concept yet, or the file itself."""
    place = path
    while folder := place.rpartition("/")[0]:
        inside = [file for file in files if file.startswith(folder + "/")]
        new = [file for file in unplaced if file.startswith(folder + "/")]
        if len(new) < 2 or len(new) * 2 <= len(inside):
            break
        place = folder
    return place


def _assign_concepts(graph: Graph) -> None:
    config = graph.config
    files = {node_id: node for node_id, node in graph.nodes.items() if node["kind"] == "file"}
    unplaced: list[str] = []
    for path, node in files.items():
        tag = _TAG.search(node["doc"])
        folder = path.rpartition("/")[0]
        while not tag and folder:
            tag = _TAG.search(files.get(folder + "/__init__.py", {}).get("doc", ""))
            folder = folder.rpartition("/")[0]
        if tag and tag[1] not in config.concepts:
            problem = f"{path} names the concept {tag[1]}, which {CONFIG} does not list."
            graph.problems.append((path, problem))
            tag = None
        key = short_path(path)
        match = tag[1] if tag else next((c for rule, c in config.rules if rule.search(key)), None)
        if match:
            node["concept"] = match
        else:
            unplaced.append(path)
    shared = next(c for c, concept in config.concepts.items() if concept.get("shared"))
    places: dict[str, list[str]] = {}
    for path in unplaced:
        places.setdefault(_new_place(path, unplaced, files), []).append(path)
    for place, paths in places.items():
        near: Counter[str] = Counter()
        for link in graph.links:
            ends = [node_id.split("::")[0] for node_id in link]
            if (ends[0] in paths) != (ends[1] in paths):
                other = files[ends[ends[0] in paths]].get("concept")
                near.update([other] if other and other != shared else [])
        guess = near.most_common(1)[0][0] if near else shared
        for path in paths:
            files[path]["concept"] = guess
        where = place if place in files else place + "/__init__.py"
        fix = f"add a word of its path to a concept under `paths` in {CONFIG}"
        if where in files:
            text = "docstring" if where.endswith(".py") else "opening comment"
            its = "its" if where == place else "its __init__.py"
            line = f"line such as `Concept: {guess}`" if near else "`Concept:` line"
            fix = f"end {its} {text} with a {line}"
        problem = f"{place} fits no concept: {fix}. If it is a new one, list it in {CONFIG}."
        graph.problems.append((where if where in files else CONFIG, problem))
    empty = config.concepts.keys() - {node["concept"] for node in files.values()}
    for concept in sorted(empty):
        problem = f"No file belongs to the concept {concept}: fix its words or remove it."
        graph.problems.append((CONFIG, problem))
    for node in files.values():
        del node["doc"]


def scan(root: Path, config: Config) -> Graph:
    graph = Graph(config)
    _Python(root, graph)
    if (root / "web/src").is_dir():
        _scan_web(root, graph)
    _add_folders(root, graph)
    _assign_concepts(graph)
    return graph
