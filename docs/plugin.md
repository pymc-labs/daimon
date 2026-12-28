# Claude Code plugin

Let people ask the daimons in your Slack workspaces and Discord servers a
question from inside Claude Code. Read this before you install the plugin: it
covers what the server side needs. Teams has no login mount, so the plugin
cannot reach daimons on Teams.

## What the plugin is

The plugin declares two HTTP MCP servers, `daimon-slack` and `daimon-discord`,
and carries no credentials. It adds one skill, `daimon-context`, which routes a
question about team context to the right daimons and merges their answers, and
one command, `/daimon:daimon-status`, which lists what is connected. They use
the hub tools in [mcp-tools](mcp-tools.md#hub-login-mounts-hub), a surface
separate from the main MCP tool set. Install steps and login are in the
[plugin README](https://github.com/pymc-labs/daimon/blob/main/plugin/README.md).

## What a login gets you

A login proves one platform identity and its workspaces. Daimon intersects
those with the workspaces where it is installed and ready, on every call. It
then finds or creates your account in each, as in chat. A turn started from
Claude Code is permission-checked and billed as you in that workspace. Slack
reads run with your own Slack visibility. The `artifact_*` tools publish and
manage [pages](artifacts.md) as you, under the daimon you name. On Discord a
login also reaches the [connections](connections.md) you can use.

Reading company data from the Spaces you belong to requires a Discord sign-in and
[connections](connections.md) turned on. Where they are off, no app or agent reads it. To read it through
an agent, start a fresh conversation without a file. You can reopen it only with the same Discord
sign-in.

After reading company
data, the agent can keep reading and working with company data. Start a new
conversation for other work, or ask in a Daimon chat. If an admin enables
`monitor_mcp`, workspace admins can read these answers, including company data.
Monitoring is off by default.

If an older conversation says "Start a new conversation", its answering agent changed.
Start another conversation in that workspace.

If you see no daimons, the plugin is rarely the cause. You may not have
authenticated that server with `/mcp`, Daimon may not be installed in any of
your workspaces, or the deployment may have no mount for that platform.

## Confirm changes and edit Google files

With a Discord sign-in, your app can change company data through its
[connection](connections.md) with `make_change`, in one step. The change is made
as soon as your app calls it, so your app is what asks you. The same change sent
again within five minutes is not made twice: it answers with what happened.

When you ask an agent from your app, it prepares the change and your app asks
you to confirm it.

To edit a Google file, approve the request for that file in your app. Daimon can
read its outline and make up to 100 edits in that conversation for 30 minutes.
To end the permission early, ask your app to stop editing
(`stop_document_edits`).

Keep confirmation on for these tools. Apps that offer "always allow" remember
your choice by tool name.

The approval prompt was tried in Claude Code and command-line Codex.
Claude Code prompts because Daimon marks the tools for confirmation, even
with allow rules. In command-line Codex, skip "always allow" to keep the prompt.

ChatGPT, Claude in a browser or on desktop, and Codex desktop can remember
"always allow". Keep the prompt on. OpenCode skips the prompt by default.
Set it to ask.

## Before you install

- **Point it at your deployment.** It defaults to the hosted one. Set
  `DAIMON_MCP_URL` to your origin, scheme and host only.
- **Log in per server.** Installing authenticates nothing. Run `/mcp` and
  authenticate each platform you want.
- **Expect normal billing checks.** A turn started through the hub runs the same
  balance and allowance checks as any MCP turn, so a workspace out of credit refuses it
  up front. Its cost is debited when a later read or the scheduler's usage
  sweep settles the session, as for any MCP turn. See [billing](billing.md).
- **Install from a checkout.** Run `claude --plugin-dir ./plugin`. The plugin is
  not published to a marketplace.

## Set up the login mounts

The plugin talks to `<origin>/slack/mcp` and `<origin>/discord/mcp`. Each is a
URL path on the MCP server with its own OAuth proxy, so a Slack login token is
never checked by the Discord proxy. A platform's mount appears only when you set
that platform's client ID and secret in the
[`DAIMON_HUB__*` settings](configuration.md#hub). You can offer one platform,
both or neither.

Each mount needs its own OAuth app, plus:

- `DAIMON_CRYPTO__KEYS`, because login state is encrypted at rest.
- [`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url) or
  [`DAIMON_HUB__PUBLIC_URL`](configuration.md#daimon_hub__public_url), the origin
  the mounts are served from. The server refuses to boot if a mount is
  configured without them.

Set `DAIMON_HUB__PUBLIC_URL` when coding agents reach the mounts on a different
hostname from `DAIMON_MCP__PUBLIC_URL`. Changing `DAIMON_MCP__PUBLIC_URL`
instead re-points every agent's stored MCP credential.

Register these redirect URIs on the OAuth apps, where `{origin}` is
`DAIMON_HUB__PUBLIC_URL`, or `DAIMON_MCP__PUBLIC_URL` without the trailing
`/mcp` when that is unset:

- Slack: `{origin}/slack/auth/callback`
- Discord: `{origin}/discord/auth/callback`

The Discord app requests the `identify` and `guilds` scopes. The Slack app
requests user scopes (`users:read`, `channels:history`, `groups:history`,
`channels:read`, `groups:read`, `im:history`, `mpim:history`, `im:read`,
`mpim:read`, `search:read`), so Daimon reads Slack as the person asking and
never sees a channel they cannot.

A login reaches only workspaces where Daimon is installed and ready, checked on
every call. Membership is re-read when a login token is issued or refreshed. A
Slack token stops working as soon as its user leaves the workspace. Someone
removed from a Discord server keeps that server's daimons until their Discord
token expires.

[`DAIMON_HUB__ALLOWED_CLIENT_REDIRECT_URIS`](configuration.md#daimon_hub__allowed_client_redirect_uris)
limits which apps may complete a login. The default covers apps on your own
computer, Claude, ChatGPT, Cursor in a browser and VS Code. A custom list replaces
the default, so copy the entries you want to keep.

Run the scheduler alongside the mounts. It prunes expired login state, and
without it the table grows by a row per login attempt.
