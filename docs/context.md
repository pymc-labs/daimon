# Context and repository memory

Daimon can add context from a configured MCP provider and keep shared notes about an agent's working repository. These features have separate settings and data flows.

## Bind a provider

A context provider is an MCP server Daimon asks for short cards before a turn. Daimon places those cards before the person's message. A separate once-per-session part can be added to the system message. This feature differs from per-turn MCP context, which asks the agent's own MCP servers; each has its own switch.

Only a deployment operator can bind a provider, using the host shell:

```bash
daimon context-provider set provider.json --tenant TENANT_UUID --channel CHANNEL_ID --agent AGENT_ID
```

The provider file names an HTTPS endpoint and the environment variable holding its bearer credential. The bearer is read from the host environment and is not stored in the binding. Leave out `--channel` or `--agent` to use broader scope. The most specific matching binding applies, in this order: channel and agent, channel, agent, then tenant. Without a matching binding, the turn proceeds without context.

To disable a binding, set `"enabled": false` and run the same command with the same selectors. A disabled binding still takes precedence over broader bindings. There is no delete command.

### What a provider receives

Daimon calls `context_cards_for_turn` over MCP. The provider returns a version 1 `ContextResponse` in `structuredContent`, as JSON or SSE. The request names the tenant, channel, thread, agent and requester, plus `deadline_ms`. Discord requests also include the original message text and mentions. A DM uses its private conversation ID for the channel and thread.

The request does not grant access to data. The provider must verify the requester and apply its own access rules before returning context. Send only data that the configured provider may process.

Cards reach every provider's model: Claude, Gemini, OpenAI and self-hosted agents. The once-per-session system part goes in the system message on Claude models and in the person's message on any other model, including a Claude model served by a gateway.

| Limit | Default |
| --- | ---: |
| First call in a session | 400 ms, reduced by `first_call_timeout_ms` |
| Later calls | 200 ms, reduced by `timeout_ms` |
| Response size | 64 KiB |
| Cards per turn | 2,500 tokens, reduced by `max_tokens` |
| System part | 1,000 tokens, up to 2,000 with `system_max_tokens` |

Token estimates use characters divided by 3.5. Daimon does not retry failed context calls. A timeout, refusal, oversized response or invalid response lets the turn continue without that context. Logs contain the tenant and error type, not provider text or credentials.

The endpoint must use HTTPS. Daimon does not follow redirects or use proxies or cookies. Discord, Slack, Teams and the scheduler open connections to enabled providers at startup and send an unauthenticated `GET /health` about every 200 seconds. Received cards are remembered in memory for the session; a restart can send them again, and content already sent cannot be recalled.

## What it holds

<a id="what-it-holds"></a>

Repository memory stores notes and rules for a GitHub repository. It is off by default. Entries are keyed by tenant, repository and title:

- **Directives** contain rules and are included in each turn.
- **References** contain pointers. Daimon lists their titles and the agent reads a reference when needed.

An entry can be shared or personal to its author. Anyone using the repository can replace or delete a shared entry. Only its author can see or change a personal entry. Shared threads receive no personal directives. Account erasure deletes personal entries and removes the person's name from shared entries.

The tools `repo_memory_list`, `repo_memory_view`, `repo_memory_save` and `repo_memory_delete` act on the agent's approved working repository. Reading a different repository with `repo=` requires both an agent grant and the person's GitHub access.

Memory is sent again only when it changed since the previous turn. At most 512 entries and 48 KB are included in a turn. A directive that does not fit is represented by a pointer to its full text. Saving and deleting are refused in restricted, held and read-only conversations. Routines, watches and other unattended turns may receive shared entries, but cannot use the memory tools.

### Enable repository memory

1. Apply the database migration.
2. Freeze writes to the old memory and import it offline with `scripts/import_repo_memory.py`. The script's docstring describes the input format. Compare the dry-run and applied manifests. Keep exports outside the repository. See [Import repository memory](imports.md#import-repository-memory).
3. Set `DAIMON_REPO_MEMORY__LEGACY_MCP_SERVER_NAMES` to the old memory server names so its list and view tools are hidden.
4. If a repository keeps its reviewed facts in Git, list it in `DAIMON_REPO_MEMORY__REVIEWED_REPOSITORIES` (a JSON array) on every process. Daimon then refuses reference notes for it and asks for a pull request.
5. Set `DAIMON_REPO_MEMORY__ENABLED` on every process. Then enable or disable the feature for a workspace, agent, channel or thread in [Features](features.md#repository-memory), or turn it off deployment-wide with `DAIMON_FEATURES__REPO_MEMORY=off`.
6. Retire existing conversations and confirm the four tools show the imported entries.

After native writes begin, a rollback requires reconciling those writes first. Turning the switch off alone restores stale memory.
