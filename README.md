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

[Run Daimon locally](docs/quickstart.md)

</div>

## One workflow across teams

Two teams can ask the same question in different channels. Both can run the same reviewed calculation, even when they have access to different records.

**Access.** Daimon checks [workspace and channel permissions](docs/permissions.md). Your data service checks which records it can return to that audience.

**Execution.** Put the calculation behind a [tool](docs/mcp-servers.md) and call it from a fixed [workflow step](docs/workflows.md). That step runs the code your team selected. In a free-form conversation, the agent can choose whether to call the tool.

**Approval.** A team can automate report preparation and reserve publication for a reviewer. Add an [approval step](docs/workflows.md#asks-in-chat) before publication. For live runs, leave self-approval disabled so the person who started the run cannot approve that step. Route rejection and timeout to a stop.

A workflow Action uses the agent’s credentials. Limit those credentials to the records its audience may see. For interactive calls, a [signed request](docs/mcp-servers.md#let-a-server-verify-who-is-calling) lets a compatible server verify who asked.

## Verify a workflow before rollout

Use synthetic records and an isolated destination. Publish a [numbered workflow version](docs/workflows.md) and run it in live mode there. Test mode sends every approval to the tester and skips real writes. Repeat these checks after changes.

1. Run the same calculation from two channels. Verify that each result includes only records its audience may see.
2. With self-approval disabled, try to approve your own run. Confirm that Daimon refuses. Have the designated reviewer reject it and check that nothing was published.
3. Start a fresh run and have the reviewer approve it. Confirm that the destination received exactly the change you reviewed.

Use [`daimon workflows verify`](docs/workflows.md#cli) to check the integrity of the run record. Check the publishing service’s own records to confirm what changed there.

## What runs where

You operate Daimon and Postgres. Requests can enter through [Microsoft Teams](docs/teams.md), [Slack](docs/slack.md), Discord or a schedule. Daimon applies its rules to calls routed through it.

```mermaid
flowchart TD
    A["Chat or schedule"] --> B["Daimon workers"]
    B <--> C[("Postgres<br/>Session data")]
    B <--> D["Model<br/>provider"]
    B --> E["Tool rules<br/>and approval"]
    E -->|Allowed| F["Your server<br/>checks access"]
```

The [provider comparison](docs/providers.md#compare-backends) covers Anthropic Managed Agents, the OpenAI Agents API and Gemini managed agents. Review [which messages, files and tool results can reach your provider](PRIVACY.md).

The repository includes [Azure Container Apps templates](docs/self-hosting.md#deploy-on-azure). You can also use [Google Cloud Run](docs/compute.md) for temporary compute sessions.

During [upgrades](docs/operations.md#deploy-without-dropping-turns), workers stop accepting new mentions and give active requests up to a minute to finish. On restart, Daimon recovers completed replies or marks interrupted requests.

## Evaluate a deployment

Start with the [local quickstart](docs/quickstart.md) using Docker Compose, a model provider and a Discord server you control. For a team deployment, review [self-hosting](docs/self-hosting.md), [data isolation](docs/isolation.md) and [security](SECURITY.md).

Browse the [documentation](docs/README.md), read the [release notes](CHANGELOG.md) or see [how to contribute](CONTRIBUTING.md).
