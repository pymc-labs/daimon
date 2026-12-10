<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core

Core's own modules directly in this folder, such as access decisions, config scopes and away status; each subpackage is its own area.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Access decisions: `packages/core/daimon/core/authz.py`
- Away status and its reaction: `packages/core/daimon/core/away.py`, `packages/adapters/discord/daimon/adapters/discord/away_reaction.py`

## Rules

- No new module goes directly in this folder unless `scripts/core_module_allow.json` lists it; put it in the subpackage of its area.
- Follow the [rules for new code](../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../architecture.toml).

## Areas inside this one

- `daimon.core.artifacts` (`packages/core/daimon/core/artifacts/`): The storage boundary for artifacts: upload a private object and return a time-limited link to it.
- `daimon.core.audience` (`packages/core/daimon/core/audience/`): Who may read what: access expressions of holder keys that stored records carry, a person's whole identity read inside a read, the one predicate that decides it, and the workspace a transaction names for the row rules that read it.
- `daimon.core.broker` (`packages/core/daimon/core/broker/`): Token broker dispatch: one async function over a stateless registry of token providers.
- `daimon.core.changes` (`packages/core/daimon/core/changes/`): Changes a tool makes for a person: the one decision for a call of Daimon's own tool, the change and its journal row in one transaction, and the undo by the person who made it.
- `daimon.core.continuity` (`packages/core/daimon/core/continuity/`): Turns that run later in a thread: hand-overs to another agent, the durable wake queue, one-shot timers, and watches with their polls, page events and reports.
- `daimon.core.data_store` (`packages/core/daimon/core/data_store/`): Opening the data store: its engine, its login's roles and the check at start that it is main's own database under a login that reads no table of main's; and main's one call into the store, an account purge's request to take a person out of copied Discord history.
- `daimon.core.defaults` (`packages/core/daimon/core/defaults/`): Seeds and reconciles the default agents, environments and skills (`apply_defaults`), provisions a new workspace and exports one for recovery.
- `daimon.core.described` (`packages/core/daimon/core/described/`): One description per built-in tool, and the lists computed from it.
- `daimon.core.directory` (`packages/core/daimon/core/directory/`): Who reads which room, as the chat platform last answered: rooms, their readers and populations, people and their origins, the mark of main's facts it was written from, and the count that moves when any of it changes.
- `daimon.core.extend` (`packages/core/daimon/core/extend/`): What a tool says about itself, written once: Daimon's own tools (what one call does, who reads what it writes, whether it opens access and how it is undone), and the add-on interface a package installed beside Daimon declares a read-only tool family through.
- `daimon.core.features` (`packages/core/daimon/core/features/`): Every per-place feature: the registry, the resolver, the snapshot each session reads, the one writer, and the session toolset features decide.
- `daimon.core.fire` (`packages/core/daimon/core/fire/`): One fire of an unattended turn, for a routine or a workflow step: whether it may run, the turn, its posts and its failure, over a `FireStore`.
- `daimon.core.limits` (`packages/core/daimon/core/limits/`): Rate budgets in Postgres for the background clients that call one provider for one key: the Discord bot's budget for the clients that copy a server.
- `daimon.core.mcp_oauth` (`packages/core/daimon/core/mcp_oauth/`): OAuth for MCP servers that require it: discovery, the authorization-code flow, the stored grant and the connector tokens Daimon refreshes.
- `daimon.core.mcp_skills` (`packages/core/daimon/core/mcp_skills/`): Skills served by MCP servers (the MCP Skills extension), added to an agent on request.
- `daimon.core.media` (`packages/core/daimon/core/media/`): What a message carries: attachment lines for the agent, filenames, image limits, video and YouTube links.
- `daimon.core.notebooks` (`packages/core/daimon/core/notebooks/`): Publishing notebooks to the notebook host: its client, slugs, upload links, data attachment and rate limits.
- `daimon.core.outbound` (`packages/core/daimon/core/outbound/`): What the agent's posts may do: how mentions render, who asked never to be tagged, and how far one turn may reach.
- `daimon.core.posted_controls` (`packages/core/daimon/core/posted_controls/`): Posted control cards: the platform-neutral model, Slack and Teams rendering, approval cards and their wait, the routine panel and Always allow.
- `daimon.core.reports` (`packages/core/daimon/core/reports/`): Report host client and publish orchestration.
- `daimon.core.server_skills` (`packages/core/daimon/core/server_skills/`): Skills a connected server serves: mirrored into the library and kept current, with updates gated and following agents repinned.
- `daimon.core.skill_sync` (`packages/core/daimon/core/skill_sync/`): Syncing skills from GitHub repositories: fetch and bundle, upload only changed content, and resync on a push through the GitHub App.
- `daimon.core.skills` (`packages/core/daimon/core/skills/`): Skills on an agent: fetch a repository or take a pasted or uploaded skill, check it, upload and attach it, and keep a delete from stranding it.
- `daimon.core.stores` (`packages/core/daimon/core/stores/`): Free async functions over the core tables, returning the Pydantic types in `stores/domain.py`.
- `daimon.core.turn` (`packages/core/daimon/core/turn/`): The turn pipeline: admission and spend caps, session preparation, the driver, each provider's runtime and how a turn ended.
- `daimon.core.wizard` (`packages/core/daimon/core/wizard/`): Agent-authored, multi-step forms, platform-neutral: the spec, state, the one transition, screens and expiry.
- `daimon.core.workflows` (`packages/core/daimon/core/workflows/`): Workflows: the spec, the run engine and its steps, triggers, waits and approvals, delivery, access and the run ledger.
- `daimon.core.workspace_file` (`packages/core/daimon/core/workspace_file/`): A workspace's own file: its groups of people and who reads each add-on's shared results, planned against the head, applied as a revision and exported.

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
