"""What people rely on when they add code: where it lands on the map and what they are told."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from build import compare, summarize
from scan import Graph, load_config, scan

CONFIG = """
paths = [["billing", "billing"], ["base", "ids"]]
[areas.money]
name = "Money"
desc = "What things cost."
[areas.money.concepts.billing]
name = "Billing"
desc = "Invoices."
[areas.money.concepts.credits]
name = "Credits"
desc = "Prepaid balance."
[areas.rest]
name = "Rest"
desc = "Everything else."
[areas.rest.concepts.base]
name = "Base"
desc = "Used everywhere."
shared = true
[folders]
"packages/core/daimon/core" = "The core."
"""
CORE = "packages/core/daimon/core/"
FILES = {
    CORE + "ids.py": "def new_id(): return 1\n",
    CORE + "billing.py": "from daimon.core.ids import new_id\ndef charge(): return new_id()\n",
    CORE + "wallet/__init__.py": '"""The wallet.\n\nConcept: credits\n"""\n',
    CORE + "wallet/top_up.py": "from daimon.core.billing import charge\nPAID = charge\n",
}


def graph(files: dict[str, str]) -> Graph:
    with tempfile.TemporaryDirectory() as root:
        for name, text in files.items():
            path = Path(root) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        return scan(Path(root), load_config(CONFIG))


class Blueprint(unittest.TestCase):
    def test_a_file_belongs_to_its_tag_then_its_folders_then_its_path(self) -> None:
        result = graph(FILES | {CORE + "billing_base.py": '"""Rates.\n\nConcept: base\n"""\n'})
        concepts = {i: n["concept"] for i, n in result.nodes.items() if n["kind"] == "file"}
        self.assertEqual(concepts[CORE + "billing.py"], "billing")
        self.assertEqual(concepts[CORE + "wallet/top_up.py"], "credits")
        self.assertEqual(concepts[CORE + "billing_base.py"], "base")
        self.assertEqual(result.problems, [])

    def test_links_reach_the_definition(self) -> None:
        links = graph(FILES).links
        self.assertIn((CORE + "billing.py::charge", CORE + "ids.py::new_id"), links)
        self.assertIn((CORE + "wallet/top_up.py", CORE + "billing.py::charge"), links)

    def test_a_new_folder_is_one_request_with_a_likely_concept(self) -> None:
        new = {
            CORE + "refund/__init__.py": "",
            CORE + "refund/send.py": "from daimon.core.billing import charge\nBACK = charge\n",
        }
        [(path, message)] = graph(FILES | new).problems
        self.assertEqual(path, CORE + "refund/__init__.py")
        self.assertIn("`Concept: billing`", message)

    def test_a_large_folder_needs_a_description(self) -> None:
        many = {CORE + f"billing/part{i}.py": "X = 1\n" for i in range(5)}
        [(_, message)] = graph(FILES | many).problems
        self.assertIn("core/billing has no description", message)
        described = many | {CORE + "billing/__init__.py": '"""How invoices are made."""\n'}
        self.assertEqual(graph(FILES | described).problems, [])

    def test_docstrings_and_empty_definitions_are_a_plan(self) -> None:
        plan = '"""Send invoices."""\n\n\ndef send(to: str) -> None:\n    """Send one."""\n'
        path = CORE + "billing_mail.py"
        self.assertTrue(graph(FILES | {path: plan}).nodes[path]["planned"])
        self.assertFalse(graph(FILES | {path: plan + "    print(to)\n"}).nodes[path]["planned"])

    def test_the_web_app_is_mapped_too(self) -> None:
        web = {
            "web/src/billing/api.ts": "export function load() { return 1 }\n",
            "web/src/billing/Page.tsx": "import { load } from './api'\nexport const Page = load\n",
        }
        result = graph(FILES | web)
        self.assertEqual(result.nodes["web/src/billing/api.ts"]["concept"], "billing")
        used = {used for user, used in result.links if user.startswith("web/src/billing/Page")}
        self.assertIn("web/src/billing/api.ts::load", used)

    def test_a_change_lists_what_was_added_moved_and_removed(self) -> None:
        after = dict(FILES)
        after[CORE + "billing.py"] = '"""Charges.\n\nConcept: credits\n"""\n' + after.pop(
            CORE + "billing.py"
        )
        after[CORE + "billing_new.py"] = "X = 1\n"
        del after[CORE + "wallet/top_up.py"]
        base, head = graph(FILES), graph(after)
        change = compare(base, head)
        status = {node["id"]: node["status"] for node in change["nodes"]}
        self.assertEqual(status[CORE + "billing.py"], "changed")
        self.assertEqual(status[CORE + "billing_new.py"], "added")
        self.assertEqual(status[CORE + "wallet/top_up.py"], "removed")
        self.assertNotIn(CORE + "ids.py", status)
        text = summarize(base, head, change, [])
        self.assertIn("| Credits | 1 changed, 1 removed |", text)
        self.assertIn("`billing.py` (Billing → Credits)", text)
        self.assertIn("No concept", summarize(base, base, compare(base, base), []))


if __name__ == "__main__":
    unittest.main()
