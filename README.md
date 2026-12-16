<div align="center">
  <img src="assets/daimon-avatar.svg" width="88" alt="Daimon OS">

# Daimon

[![CI](https://github.com/pymc-labs/daimon/actions/workflows/ci.yml/badge.svg)](https://github.com/pymc-labs/daimon/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Checked with pyright](https://microsoft.github.io/pyright/img/pyright_badge.svg)](https://microsoft.github.io/pyright/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

**The governance layer for enterprise agent workflows**

Define which tools agents can use, require independent approval for changes and verify the record of each workflow run.

[Test a two-person approval](docs/how-daimon-works.md#test-a-two-person-approval) &nbsp;&nbsp; [Run Daimon locally](docs/quickstart.md)

</div>

## One workflow across teams

Two teams run the same workflow. Each sees only the records its data service permits. In this example, two reviewers must approve the result before it can be published.

```mermaid
flowchart TD
    A["Run the reviewed calculation<br/>on permitted records"] --> B{"Two reviewers<br/>approve?"}
    B -->|Yes| C["Publish the result"]
    B -->|Rejection or timeout| D["Stop without<br/>publishing"]
    C -.-> E["Verify the run record<br/>with the CLI"]
    D -.-> E
```

**Access.** Daimon checks [workspace and channel permissions](docs/permissions.md). Your data service checks which records it can return to that audience.

**Execution.** Put the calculation behind a [tool](docs/mcp-servers.md) and call it from a fixed [workflow step](docs/workflows.md). That step runs the code your team selected.

**Approval.** Set the [approval step](docs/workflows.md#asks-in-chat) to require two approvals and disable self-approval. The person who starts a live run cannot approve it, even if they’re a listed reviewer. Each reviewer counts once.

A workflow Action uses the agent’s credentials. Limit those credentials to the records its audience may see. For interactive calls, a [signed request](docs/mcp-servers.md#let-a-server-verify-who-is-calling) lets a compatible server verify who asked.

## Verify a workflow before rollout

Run the same calculation from two channels using synthetic records. Check that each audience sees only the records it may access.

[Test a two-person approval](docs/how-daimon-works.md#test-a-two-person-approval) in live mode against an isolated destination. Test mode sends every approval to the tester and skips real writes.

Use [`daimon workflows verify`](docs/workflows.md#cli) to check the integrity of the run record. Check the publishing service’s own records to confirm what changed there.

## What runs where

You operate Daimon and Postgres. Requests can enter through [Microsoft Teams](docs/teams.md), [Slack](docs/slack.md), Discord or a schedule. Developers can [call a Daimon agent](docs/web.md#agent-setup-beyond-the-config) from Claude Code, Codex or another compatible MCP client. Daimon applies its rules to calls routed through it.

The [provider comparison](docs/providers.md#compare-backends) covers Anthropic Managed Agents, the OpenAI Agents API and Gemini managed agents. Review [which messages, files and tool results can reach your provider](PRIVACY.md).

The repository includes [Azure Container Apps templates](docs/self-hosting.md#deploy-on-azure). You can also use [Google Cloud Run](docs/compute.md) for temporary compute sessions.

During [upgrades](docs/operations.md#deploy-without-dropping-turns), workers stop accepting new mentions and give active requests up to a minute to finish. On restart, Daimon recovers completed replies or marks interrupted requests.

## Evaluate a deployment

Start with the [local quickstart](docs/quickstart.md) using Docker Compose, a model provider and a Discord server you control. For a team deployment, review [self-hosting](docs/self-hosting.md), [data isolation](docs/isolation.md) and [security](SECURITY.md).

Browse the [documentation](docs/README.md), read the [release notes](CHANGELOG.md) or see [how to contribute](CONTRIBUTING.md).
