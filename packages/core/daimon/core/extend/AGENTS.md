<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.extend

What a tool says about itself, written once: Daimon's own tools (what one call does, who reads what it writes, whether it opens access and how it is undone), and the add-on interface a package installed beside Daimon declares a read-only tool family through.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/extend/` |
| Public API | `daimon.core.extend` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Add a fact to a tool's declaration, or change what one of its values means: `packages/core/daimon/core/extend/decl.py`
- The add-on interface: its types, its limits and its version: `packages/core/daimon/core/extend/addons.py`, `packages/core/tests/extend/test_addon_interface.py`
- Which add-ons load, and why one is refused: `packages/core/daimon/core/extend/loader.py`, `packages/core/daimon/core/extend/checks.py`
- The checks an add-on's own tests run, and the label meanings as cases: `packages/core/daimon/core/extend/conformance.py`, `packages/core/daimon/core/extend/checks.py`
- An operator's binding of a family's connection in a workspace: `packages/core/daimon/core/stores/addon_bindings.py`, `packages/adapters/cli/daimon/adapters/cli/commands/addons.py`

## Rules

- A fact goes on a declaration only when the code that runs a change reads it.
- Whether a call reaches people outside the workspace is read from its destination, never from its effect or its name.
- A declaration that breaks a rule of its type is refused when it is made (`DeclarationRefused`), never when a call runs.
- Other code imports every name from `daimon.core.extend`, never from its inner modules; add-on tests also use `daimon.core.extend.conformance`.
- Daimon's own tools' declaration (`ToolDecl`) and an add-on's read family (`FamilyDecl`) stay apart.
- An add-on imports nothing of Daimon's but `daimon.core.extend`, and the interface imports no runtime and no store: the id kit, errors and Pydantic only.
- A change to a public name, a field, a limit or a signature of the add-on interface bumps `API_VERSION` and pins the new shape in `packages/core/tests/extend/test_addon_interface.py`.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
