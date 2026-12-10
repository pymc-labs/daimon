<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.stores

Free async functions over the core tables, returning the Pydantic types in `stores/domain.py`.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/stores/` |
| Public API | `daimon.core.stores` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Config cascade: `packages/core/daimon/core/stores/scoped_config_read.py`, `packages/core/daimon/core/scope.py`
- A person's links to their accounts at outside tools: `packages/core/daimon/core/stores/account_identities.py`, `packages/adapters/cli/daimon/adapters/cli/commands/identity.py`

## Rules

- Only `daimon.core.stores` and `daimon.core.defaults` import the ORM module `daimon.core._models`; other code reads the Pydantic models in `stores/domain.py`.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
