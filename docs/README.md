# Daimon

Daimon is a governance layer for enterprise agent workflows. Define who can use an agent, which tools it can call and which actions require approval. Test those rules before rolling a workflow out to more teams.

## Evaluate it for your team

- [Trace a shared calculation](how-daimon-works.md) from two conversations to one shared tool.
- [Check who can use an agent](permissions.md), [who approves a change](approvals.md) and [what can run unattended](unattended.md).
- [Review data isolation](isolation.md) and [what operators can audit](operations.md#audit-security-events).
- [Build a workflow](workflows.md) and [verify its run record](workflows.md#cli).

## Try it

- [Get a first reply in Discord](quickstart.md) with Docker Compose. Try the sample orders before connecting company data.
- Connect [Slack](slack.md) or [Microsoft Teams](teams.md).
- See what a restart does in [Discord](discord-restarts.md), [Slack](slack-restarts.md) or [Teams](teams-restarts.md).
<!-- knowledge: web -->
- [Open the web app](web.md).
<!-- /knowledge -->
- [Connect a tool](mcp-servers.md).
- [Share a connection](connections.md) with your team.
- [Limit GitHub access for each person](github-person-access.md).
- [Choose who gets messages from Daimon](messages.md).
- [Add a skill a server serves](mcp-skills.md).
- [Build a tool server](door-package.md) that Daimon calls with a signed identity.

## Run it yourself

[Choose a model provider](providers.md), [set up a deployment](self-hosting.md) and [set usage limits](billing.md). See the [architecture](architecture.md) for what runs where.

[Import people and routines](imports.md) from another system or [connect a context provider](context.md).

[Move a workspace to a signed tool server](switch-day.md).

[Limit which workspaces may install](allowed-workspaces.md).

[Delete stored agent memory](delete-memory.md) from an inventory.

[Choose who runs an agent's model](model-hosts.md).

## Reference

- [Configuration](https://pymc-labs.github.io/daimon/configuration/)
- [Features](https://pymc-labs.github.io/daimon/features/)
- [MCP tools](https://pymc-labs.github.io/daimon/mcp-tools/)
