<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.turn

The turn pipeline: admission and spend caps, session preparation, the driver, each provider's runtime and how a turn ended.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/turn/` |
| Public API | `daimon.core.turn` |
| Test seam | `daimon.core.turn.ports` |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Admission gates: `packages/core/daimon/core/turn/admission.py`
- Session creation and reuse: `packages/core/daimon/core/turn/prepare.py`, `packages/core/daimon/core/session_preparation.py`
- The event loop and status card: `packages/core/daimon/core/turn/driver.py`, `packages/core/daimon/core/turn/lifecycle.py`
- Why a turn ended: `packages/core/daimon/core/turn/termination.py`, `packages/core/daimon/core/turn/notices.py`
- A port the turn calls through, which its tests replace with a fake: `packages/core/daimon/core/turn/ports.py`, `packages/core/daimon/core/turn/sdk_ports.py`

## Rules

- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
