<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.testing

Shared test fixtures, fakes and harnesses for every package's tests.

| | |
| --- | --- |
| Folder | `packages/testing/daimon/testing/` |
| Public API | `daimon.testing` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- Product code never imports it.
- Follow the [rules for new code](../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../architecture.toml).

## Areas inside this one

- `daimon.testing.demo` (`packages/testing/daimon/testing/demo/`): Server history as a booted stack: the seed of the test world, the scripted model and operator, and the driver that sends the calls to the real MCP servers and runs the real `daimon` commands (`compose.demo.yml`), and the copy's proof against the Discord stand-in.
- `daimon.testing.discord_standin` (`packages/testing/daimon/testing/discord_standin/`): A made-up Discord server answering at Discord's paths, the oracle of what Discord answers, and the launcher that runs the copy worker against it with a made-up credential.
- `daimon.testing.turn` (`packages/testing/daimon/testing/turn/`): Fakes for the turn's ports, and `deps_with_ports`, which builds `TurnDeps` with them so a turn test needs no patch.
- `daimon.testing.world` (`packages/testing/daimon/testing/world/`): The made-up test world: its people, rooms, groups and workspace file, the names it may use, and the login the app's tests connect as.

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
