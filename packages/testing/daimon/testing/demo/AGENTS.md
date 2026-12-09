<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.testing.demo

The demo chat as a booted stack: the seed of the test world, the scripted model and operator, and the driver that sends the calls to the real MCP servers and runs the real `daimon` commands (`compose.demo.yml`).

| | |
| --- | --- |
| Folder | `packages/testing/daimon/testing/demo/` |
| Public API | `daimon.testing.demo` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- An operator's step of the demo: the `daimon` command it runs and what it checks: `packages/testing/daimon/testing/demo/operator_steps.py`, `packages/testing/daimon/testing/demo/model.py`, `packages/testing/daimon/testing/demo/script.json`

## Rules

- Product code never imports it.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
