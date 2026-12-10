# Daimon

Daimon is an open source data science agent for Discord, Slack and Microsoft
Teams. Mention it in a channel and it runs the analysis in a thread, then posts
back charts, models and a notebook that reproduces the result.

These docs are for people who run Daimon on their own infrastructure and for
contributors. To use the hosted version, [add it to your
server](https://daimon.decision.ai/) instead.

## Start here

- **Try it locally:** [Quickstart](quickstart.md) gets a bot answering in
  Discord with Docker Compose.
- **Run it for a team:** [Self-hosting](self-hosting.md) covers a production
  install, then [Model providers](providers.md),
  [Operations](operations.md), [Back up and recover](backups.md),
  [Operator tokens](operator-tokens.md),
  [Compute sessions](compute.md) and [Add-ons](addons.md), the read-only tools
  you build into your image.
- **Add a platform or tool:** [Slack](slack.md),
  [Microsoft Teams](teams.md), [GitHub](github.md),
  [MCP servers](mcp-servers.md) and the
  [Claude Code plugin](plugin.md).
<!-- knowledge: web -->
- **Use it in a browser:** the [web app](web.md).
<!-- /knowledge -->
- **Shape what it does:** [Defaults](defaults.md) for agents and skills,
  [Routines](routines.md), [Workflows](workflows.md),
  [Advanced workflows](workflows-advanced.md) and [Watches](watches.md)
  for scheduled work,
  [Direct messages](direct-messages.md),
  [Repository memory](repo-memory.md),
  [Context providers](context-providers.md),
  [Lead intake](lead-intake.md), [Away status](away.md), [Ask a person](support.md) and
  [Server history](server-history.md). The [workspace file](workspace-file.md) holds a workspace's
  groups of people. [Move routines in](routine-migration.md)
  and [people in](people-migration.md) from another system.

## Understand it

- [How Daimon works](how-daimon-works.md): the concepts, and where each is
  covered.
- [Architecture](architecture.md): the packages and how a message becomes a
  turn.
- [Isolation](isolation.md), [Permissions](permissions.md) and
  [Admins](admins.md): who can see and do what.
- [Who can read a lead](lead-intake-readers.md): why a lead's readers are its
  sales channel's.
- [Approvals](approvals.md): when an agent asks before it writes.
- [Helpers and handoffs](helpers.md): agents working together.
- [Rooms with outside people](outside-people.md): which Discord rooms are
  contained or narrow, and what your own DM can read.
- [Unattended turns](unattended.md): what runs with nobody watching.
- [Billing](billing.md): how model calls are metered and gated.
- [Allowances](allowances.md): per-person spend limits.
- [Long jobs](long-jobs.md): approved work that runs on its own worker.
- [Agent identity](agent-identity.md) and
  [Managed agents](mux.md): how agents appear and run.

## Look something up

- [Configuration](configuration.md): every environment variable.
- [Features](features.md): every feature, its levels and its default. Each kind has a page with
  every value:
  [model input](features-model-input.md), [chat](features-chat.md),
  [capabilities](features-capabilities.md), [limits](features-limits.md) and
  [guardrails](features-guardrails.md).
- [Code map](code-map.md): where each part of the code lives, where to start a change, and the one name for each concept.
- [MCP tools](mcp-tools.md): every tool the agent can call.

Each is generated from the code and checked in CI.
