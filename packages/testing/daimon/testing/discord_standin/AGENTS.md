<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.testing.discord_standin

A made-up Discord server answering at Discord's paths, the oracle of what Discord answers, and the launcher that runs the copy worker against it with a made-up credential.

| | |
| --- | --- |
| Folder | `packages/testing/daimon/testing/discord_standin/` |
| Public API | `daimon.testing.discord_standin` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- The launcher never loads the deployment's settings and sends only `STANDIN_TOKEN`.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
