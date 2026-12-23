"""Build the Daimon Blueprint: one offline HTML page that maps the code by concept and by folder.

python3 scripts/blueprint/build.py               writes site/blueprint/index.html
python3 scripts/blueprint/build.py --base main   also marks what changed since main
"""

from __future__ import annotations

import argparse
import base64
import gzip
import json
import os
import subprocess
import sys
import tarfile
import tempfile
from collections import Counter
from collections.abc import Iterable, Sequence
from io import BytesIO
from pathlib import Path
from typing import Any

from scan import CONFIG, HERE, Graph, Node, load_config, scan

ROOT = HERE.parents[1]
SCRIPTS = ("icons", "model", "layout", "view", "app")
STATUSES = ("added", "changed", "removed")

Entry = dict[str, Any]


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def scan_commit(commit: str, fallback: str) -> Graph:
    """Scan another commit with its own concepts, or with ours if it predates them."""
    archive = subprocess.check_output(["git", "archive", commit], cwd=ROOT)
    with tempfile.TemporaryDirectory() as folder:
        with tarfile.open(fileobj=BytesIO(archive)) as tar:
            tar.extractall(folder, filter="data")
        config = Path(folder) / CONFIG
        return scan(Path(folder), load_config(config.read_text() if config.exists() else fallback))


def _entries(before: Iterable[Entry], after: Iterable[Entry], keys: Sequence[str]) -> list[Entry]:
    """Everything after, then what was removed, each with a status if it differs."""
    old = {entry["id"]: entry for entry in before}
    result: list[Entry] = []
    for entry in after:
        previous = old.pop(entry["id"], None)
        if previous is None:
            result.append(entry | {"status": "added"})
        elif any(previous.get(key) != entry.get(key) for key in keys):
            result.append(entry | {"status": "changed"})
        else:
            result.append(entry)
    return result + [entry | {"status": "removed"} for entry in old.values()]


def compare(base: Graph, head: Graph) -> dict[str, Any]:
    nodes = _entries(
        base.nodes.values(), head.nodes.values(), ("hash", "concept", "desc", "planned")
    )
    changed = [node for node in nodes if "status" in node]
    for node in changed:
        was = base.nodes.get(node["id"], {}).get("concept")
        if was and was != node["concept"]:
            node["was"] = was
    # Unchanged code still moves within its file, and its file or folder may grow.
    unchanged = [
        (node, base.nodes[node["id"]]) for node in nodes if "status" not in node and "loc" in node
    ]
    config, old = head.config, base.config
    names = ("name", "desc", "area")
    return {
        "areas": _entries(old.areas, config.areas, names),
        "concepts": _entries(old.concepts.values(), config.concepts.values(), names),
        "nodes": changed,
        "lines": {n["id"]: n["line"] for n, was in unchanged if n["line"] != was["line"]},
        "sizes": {n["id"]: n["loc"] for n, was in unchanged if n["loc"] != was["loc"]},
        "linksAdded": sorted(head.links - base.links),
        "linksRemoved": sorted(base.links - head.links),
    }


def summarize(base: Graph, head: Graph, change: dict[str, Any], problems: list[str]) -> str:
    """The pull request comment. MAP_URL is filled in once the page is uploaded."""
    concepts = {concept["id"]: concept for concept in change["concepts"]}
    everything = base.nodes | head.nodes
    touched = {node["id"].split("::")[0] for node in change["nodes"] if "::" in node["id"]}
    files = {
        path: node.get("status", "changed")
        for path, node in {
            **{path: everything[path] for path in touched},
            **{node["id"]: node for node in change["nodes"] if node["kind"] == "file"},
        }.items()
    }
    reworded = any("status" in entry for entry in concepts.values())
    if not files and not reworded and not problems:
        return "No concept or code structure changes.\n"

    def listed(items: list[str], limit: int = 8) -> str:
        more = f" and {len(items) - limit} more" if len(items) > limit else ""
        return ", ".join(items[:limit]) + more

    def pairs(graph: Graph) -> set[tuple[str, str]]:
        def concept(node_id: str) -> str:
            return graph.nodes[node_id.split("::")[0]]["concept"]

        # Everything uses the shared concept, so those links say nothing.
        found = {(concept(user), concept(used)) for user, used in graph.links}
        known = graph.config.concepts
        return {
            (a, b) for a, b in found if a != b and not any(known[c].get("shared") for c in (a, b))
        }

    counts: dict[str, Counter[str]] = {
        concept_id: Counter() for concept_id, entry in concepts.items() if "status" in entry
    }
    for path, status in files.items():
        counts.setdefault(everything[path]["concept"], Counter())[status] += 1
    lines = ["**[Open the map](MAP_URL)** to see these changes in place.", ""]
    lines += ["| Concept | Files |", "| --- | --- |"]
    for concept_id, count in sorted(counts.items(), key=lambda item: -item[1].total()):
        concept = concepts[concept_id]
        label = {"added": " (new)", "removed": " (removed)"}.get(concept.get("status", ""), "")
        found = [f"{count[status]} {status}" for status in STATUSES if count[status]]
        lines.append(f"| {concept['name']}{label} | {', '.join(found) or 'reworded'} |")
    names = {concept_id: concept["name"] for concept_id, concept in concepts.items()}
    moved = [
        f"`{node['name']}` ({names[node['was']]} → {names[node['concept']]})"
        for node in change["nodes"]
        if "was" in node
    ]
    planned = [f"`{n['name']}`" for n in change["nodes"] if n.get("planned")]
    links = [f"{names[a]} → {names[b]}" for a, b in sorted(pairs(head) - pairs(base))]
    for title, items in (
        ("Planned, no code yet", planned),
        ("Moved to another concept", moved),
        ("Concepts now using each other", links),
    ):
        if items:
            lines += ["", f"**{title}:** {listed(items)}"]
    if problems:
        lines += ["", "**Needs a line from you:**", *(f"- {problem}" for problem in problems)]
    return "\n".join(lines) + "\n"


def _describe_change() -> tuple[str, dict[str, str]]:
    """The pull request CI runs for, or the local branch."""
    if event_path := os.environ.get("GITHUB_EVENT_PATH"):
        pull = json.loads(Path(event_path).read_text()).get("pull_request")
        if pull:
            number = str(pull["number"])
            return number, {
                "label": f"PR #{number}",
                "title": pull["title"],
                "url": pull["html_url"],
                # CI checks out a temporary merge commit, which links should not point at.
                "sha": pull["head"]["sha"],
            }
    return "local", {"label": "Local changes", "title": git("branch", "--show-current") or "HEAD"}


def _repository() -> str:
    if name := os.environ.get("GITHUB_REPOSITORY"):
        return f"https://github.com/{name}"
    try:
        remote = git("remote", "get-url", "origin")
    except subprocess.CalledProcessError:
        return ""
    path = remote.removesuffix(".git").partition("github.com")[2]
    return f"https://github.com/{path[1:]}" if path else ""


def _slim(node: Node) -> Node:
    return {key: value for key, value in node.items() if key != "hash" and value not in ("", False)}


def page(base: Graph, base_sha: str, changes: dict[str, dict[str, Any]]) -> str:
    ids: dict[str, int] = {}

    def number(links: Iterable[tuple[str, str]]) -> list[list[int]]:
        return [[ids.setdefault(node_id, len(ids)) for node_id in link] for link in links]

    data: dict[str, Any] = {
        "repo": _repository(),
        "base": {
            "sha": base_sha,
            "areas": base.config.areas,
            "concepts": list(base.config.concepts.values()),
            "nodes": [_slim(node) for node in base.nodes.values()],
            "links": number(sorted(base.links)),
        },
        "prs": {
            key: change
            | {name: number(change[name]) for name in ("linksAdded", "linksRemoved")}
            | {"nodes": [_slim(node) for node in change["nodes"]]}
            for key, change in changes.items()
        },
    }
    data["ids"] = list(ids)
    viewer = HERE / "viewer"
    logo = base64.b64encode((ROOT / "assets/daimon-avatar.svg").read_bytes()).decode()
    packed = gzip.compress(json.dumps(data, separators=(",", ":")).encode(), mtime=0)
    html = (viewer / "index.html").read_text()
    for name, text in {
        "STYLE": (viewer / "style.css").read_text(),
        "LOGO": f"data:image/svg+xml;base64,{logo}",
        "SCRIPT": "".join((viewer / f"{name}.js").read_text() for name in SCRIPTS),
        "DATA": base64.b64encode(packed).decode(),
    }.items():
        html = html.replace(f"/*{name}*/", text)
    return html


def main() -> int:
    parser = argparse.ArgumentParser(description="Build the Daimon Blueprint.")
    parser.add_argument("out", nargs="?", type=Path, default=ROOT / "site/blueprint/index.html")
    parser.add_argument("--base", help="mark what changed since this commit or branch")
    parser.add_argument("--summary", type=Path, help="write the changes as Markdown to this file")
    parser.add_argument("--strict", action="store_true", help="fail if new code needs a line")
    args = parser.parse_args()

    config = (ROOT / CONFIG).read_text()
    head, head_sha = scan(ROOT, load_config(config)), git("rev-parse", "HEAD")
    base, base_sha, problems, changes = head, head_sha, head.problems, {}
    if args.base:
        base_sha = git("merge-base", "HEAD", args.base)
        base = scan_commit(base_sha, config)
        # What the base branch already lacked is not this change's to fix. The text after the
        # colon is advice, which can differ.
        known = {message.split(":")[0] for _, message in base.problems}
        problems = [item for item in head.problems if item[1].split(":")[0] not in known]
        change = compare(base, head)
        if args.summary:
            text = summarize(base, head, change, [message for _, message in problems])
            args.summary.write_text(text)
        key, about = _describe_change()
        changes[key] = {"sha": head_sha, "baseSha": base_sha} | about | change
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(page(base, base_sha, changes))
    for path, message in problems:
        in_ci = "GITHUB_ACTIONS" in os.environ
        print(f"::error file={path}::{message}" if in_ci else message, file=sys.stderr)
    print(args.out)
    return int(args.strict and bool(problems))


if __name__ == "__main__":
    sys.exit(main())
