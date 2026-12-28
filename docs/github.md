# GitHub

Connect a GitHub App so agents can read and write repositories, and keep their
repo skills in sync when you push. Read this if you run the deployment or
administer an agent's repositories.

## Connect GitHub

Register one GitHub App for the deployment. `<root>` below is
[`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url) without the
trailing `/mcp`. GitHub must reach it, so `localhost` works only through a tunnel.

By default the connect pages open at `<root>`: set the App's callback and setup
URLs to `<root>/oauth/github/callback` and `<root>/oauth/github/setup`.

<!-- knowledge: web -->
With the web app, the pages open on `<web>`,
[`DAIMON_WEB__PUBLIC_URL`](configuration.md#daimon_web__public_url). Set it on
every service, the MCP server included, and give the web app the App values and
crypto keys below. Add `<web>/oauth/github/callback` to the callback URLs, keep
`<root>/oauth/github/callback` for personal account links, and set the setup URL
to `<web>/oauth/github/setup`. The MCP host then sends old links and its setup
URL on to the web app.
<!-- /knowledge -->

1. Copy the App's values into `.env`: `DAIMON_GITHUB_APP__APP_ID`, `APP_SLUG`,
   `PRIVATE_KEY`, `CLIENT_ID` and `CLIENT_SECRET`. See
   [configuration](configuration.md#daimon_github_app__app_id).
2. Set [`DAIMON_CRYPTO__KEYS`](configuration.md#daimon_crypto__keys), which
   encrypts the short-lived user tokens.
3. To resync skills on push, tick **Active** under Webhook, set its URL to
   `<root>/webhooks/github`, the content type to `application/json`, and
   subscribe to **Push**. Put the webhook secret in
   [`DAIMON_GITHUB_APP__WEBHOOK_SECRET`](configuration.md#daimon_github_app__webhook_secret).
   The route mounts only when it is set, and boot fails without the App ID,
   private key and `DAIMON_CRYPTO__KEYS`.
4. Restart the services. The MCP connect routes mount only when these values and
   its public URL are present.
5. Keep the scheduler running. It removes expired connection flows and their
   encrypted tokens.

### Connect repositories to an agent

Ask an agent to connect GitHub, or run `/github connect` in Discord or Slack. A
server admin, or an owner of that agent, gets a private link bound to that
agent. An owner is not made an admin and can connect repos only to their own
agent. Members can request setup, and their request is recorded for an admin.

On the connect page, the person signs in to GitHub and picks repositories. None is
preselected. The page lists repositories the App installation covers and the
signed-in person can see, and says how many it hides. Each selection is checked
again against GitHub at confirmation, and the grants go live then. A repository
the installation does not cover needs a GitHub org owner to add it first.

By default, every connected repository is read and write for the agent, within
the App's permissions. An admin can [limit access by person](#limit-each-person-to-their-own-github-access).

The agent's working repo is checked out in its workspace. The `CLAUDE.md` in the
root of its default branch is added to the agent's instructions, up to 32,000
characters. The agent's own instructions and what the person asks come before it.
A Claude conversation keeps the version it started with; a self-hosted model reads
the file again for each reply. A `CLAUDE.md` in a subfolder is not added.

In Discord or Slack, `/github` shows the server connection, your personal
GitHub link and waiting requests. Admins and agent owners can also open GitHub
from `/agent-setup` to see an agent's repos. Admins can review requests and
disconnect the server connection.

A workspace admin can pair a chat person with a GitHub account from the CLI.
The person can have their own GitHub sign-in too; it takes precedence while active.
Removing a personal sign-in leaves the admin pairing in place.

```bash
daimon github people pair --tenant <workspace-uuid> --platform discord --user <platform-user-id> --username <github-username>
daimon github people pair --tenant <workspace-uuid> --account <account-uuid> --username <github-username>
daimon github people list --tenant <workspace-uuid>
daimon github people unpair --tenant <workspace-uuid> --platform discord --user <platform-user-id>
```

The CLI user must be a workspace admin. A pairing for a chat person without a
Daimon account takes effect when their account is created. The command records
GitHub's numeric account ID, so a username change does not move the pairing.

## Limit each person to their own GitHub access

An admin can turn on **Personal GitHub access** for one agent. Each request then
gets connected repositories the asking person's account can reach, within the
workspace and agent limits. Public repositories remain readable without an
account. Agents with multiple GitHub installations allow write access only.
Access removed on GitHub stops reaching new requests within about an hour.
Existing conversations keep work they already read.

### What a person sees

### For operators

### Issue links and grants from the CLI

Print an agent-bound link:

```bash
daimon github connect-link --tenant <workspace-uuid> --requester <platform-user-id> --agent <agent-uuid> --agent-name <agent-name>
```

Without `--agent`, the command prints a seven-day, single-use invitation that
connects repos to the workspace, minted on that workspace admin's behalf. An
admin then grants a repository to an agent:

```bash
daimon github grants add --tenant <workspace-uuid> --agent <agent-uuid> --repo <repository-id>
```

Add `--working` to make it the agent's working repo. `grants list` takes
`--tenant` and `--agent`; `grants remove` also takes `--repo`. When the
repository set is unchanged, running sessions rotate tokens in place. A changed
set closes the sessions, so the next turn mounts the new checkouts.

### Replace saved GitHub keys

GitHub App grants replace per-agent saved GitHub keys. Before upgrading from
an installation that has them, preview the loss:

```bash
daimon github retirement-preview
```

It lists the staged grants the migration deletes, and every agent that loses a
saved key or binding with its working repo and whether a live App grant covers
it. An uncovered agent loses GitHub access until an App grant is connected. The
preview stops if an unapproved agent lacks repo coverage.

To accept a loss, set `DAIMON_GITHUB_APP_ONLY_ACCEPTED_LOSS` to a
comma-separated list of agent UUIDs, for both the preview and the Alembic
migration. Without it, the migration stops before deleting rows if any agent
would lose access. It also stops when a retired credential points to more than
one workspace.

The migration asks affected live sessions to start fresh on their next turn.
After upgrading, remove the retired vault credentials:

```bash
daimon github cleanup-legacy-vault
daimon github cleanup-legacy-vault --apply
```

The first command previews, and `--apply` deletes. Run it even after the
sessions restart, because the migration does not revoke vault-side
credentials. GitHub Copilot MCP credentials for `https://api.githubcopilot.com/mcp`
are left alone. During the rollout, an old-image process may briefly reuse a
marked session until it refreshes.

## Review pull requests

Daimon can review a pull request, and answer questions about it, inside GitHub.
Start a comment on the pull request with the App's tag:

| Comment | What happens |
| --- | --- |
| `@your-app review` | Daimon posts a review, with each finding on its line |
| `@your-app` and a question | Daimon answers in the same thread |
| `@your-app stop` | Daimon stops the work running on this pull request |

Only people who can push to the repository can ask. Daimon ignores everyone else
and posts nothing. A review is always a comment: it never approves or blocks a
merge. A later review says which earlier findings are fixed and which are
still open.

In code blocks, Daimon removes hidden characters and HTML comments. It quotes
line-start slash commands and bot mentions so they cannot trigger another bot.

Daimon works from the repository and pull request alone, without chat or agent
data. Code runs in a sandbox that reaches only Python package sites. A pusher's
own fork may be checked out. Other contributions are read as text without code
execution.

### Turn on reviews

1. In the App's settings, give it **Contents** read, and **Issues** and
   **Pull requests** read and write. Subscribe to **Issue comment** and **Pull
   request review comment**. The webhook from [Connect GitHub](#connect-github) receives them.
2. Set `DAIMON_CHANNEL_GEMINI_KEY` on the scheduler. Gemini reads the pull
   requests, with the key that conversations on Gemini use.
3. Set [`DAIMON_GITHUB_REVIEWS__WORKSPACE_ID`](configuration.md#daimon_github_reviews__workspace_id)
   to the workspace that pays, and
   [`DAIMON_GITHUB_REVIEWS__OWNERS`](configuration.md#daimon_github_reviews__owners)
   to the GitHub organizations or accounts whose repositories may ask.
4. Restart all Daimon services.

Reviews are on for the named owners after setup. An admin can turn off **Pull request
reviews** for the deployment or paying workspace. Queued asks stop when it is off.
If an ask has not started within 24 hours, Daimon drops it; ask again.

### Limit and track the cost

Each request has a cost limit set by
[`DAIMON_GITHUB_REVIEWS__MAX_USD`](configuration.md#daimon_github_reviews__max_usd),
and a monthly limit set by
[`DAIMON_GITHUB_REVIEWS__MONTHLY_USD`](configuration.md#daimon_github_reviews__monthly_usd).
A request starts only if its whole limit still fits in the month. Otherwise
Daimon says so on the pull request. A run stops as soon as its measured cost reaches
the limit, or when its cost cannot be read. The provider's token ceiling is a
backstop for unreadable cost, sized from the input price. Usage can pass the limit
between measurements.

Every request is recorded with its repository, pull request, person, model,
tokens and cost. Add the costs up with:

```bash
daimon github spend --by person --days 31
```

`--by` takes `repo`, `person`, `model`, `month` or `ask`.

## The agent's GitHub MCP tool

An agent with GitHub's hosted MCP server (`https://api.githubcopilot.com/mcp`)
attached calls it with one GitHub App token from its session. A session needs
more than one token when the agent's repos span two App installations, or one
installation splits into read and write groups or into groups of 500 repos.
Called directly, the MCP tool then reaches only the working repo's group, and
other repos answer 404.

Daimon routes those sessions through itself while
[`DAIMON_GITHUB__MCP_ROUTER`](configuration.md#daimon_github__mcp_router) is
`true`, the default; set it to `false` to send new sessions direct. It needs
[`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url) and the MCP
service. When it is on, each new session that needs more than one token works
like this:

- Its `github` server points at `<root>/github/mcp`, under the same name, so the
  toolset keeps its permission policy.
- Its own vault holds a bearer that works for that session only. The bearer
  stops working when the session closes or is replaced.
- For each call, Daimon picks the token that covers the repo or owner the call
  names, and forwards the call to GitHub's server.
- A call that names only repos outside the agent's grants uses the working
  repo's token, as a direct session does: GitHub reads a public repo and
  answers 404 for a private one. A call whose granted repos need two tokens is
  refused and asks for one repo at a time. Daimon never uses a token wider than
  the agent's current grants.

Sessions that need one token, and every session created while the setting is
off, call GitHub's server directly, as before.

A session keeps the mode it started with. To roll back, set the setting to
`false` and restart. New sessions then go direct. Routed sessions keep using
the router until they end, so keep the `/github/mcp` route deployed until they
drain.

Before each production release, run this check on staging. Use a test agent
whose repos need two tokens. In a chat turn and in a turn from an MCP coding
key, read one repo from each token group with the `github` MCP tool and with
`gh`. Also ask the tool for a private repo the agent has no grant for, and
confirm that GitHub answers 404, and for a public one, and confirm that it reads.

## How pushes resync skills

A push to a bound repository's default branch refreshes the agent's skills from
that repo. A self-hosted agent keeps them in Daimon's catalog and pins each new
version on the agent. The webhook verifies the request signature, then stores a queue row
and delivery receipt before returning HTTP 200. The database keeps no webhook
body, token or tenant identity.

If saving fails, the webhook returns a non-2xx status. GitHub does not
redeliver failed deliveries by itself, so redeliver the event or reconcile the
repo and branch yourself.

The scheduler runs the queue, so it must be running. Pushes to the same repo
and branch coalesce into one row, and a push during a running sync schedules
one more pass. Each scheduler tick processes up to three rows. Transient
failures and GitHub rate limits retry with backoff, and honour `retry-after`
and rate-limit reset headers. Permanent failures, such as a lost permission, a
missing repo or an oversized skill, end the job and are logged. A retryable
failure keeps the row pending with its last error until a later pass succeeds.

If several active agents in a tenant share one Daimon name, the sync refuses
and logs it until you archive the duplicates. A new push on the default branch
then starts another pass.

The GitHub panel in the agent editor shows the agent's repos, how many skills each
holds and whether the latest sync failed. Its **Resync** button syncs the repo skills
at once, unless a sync is already running. Each skill's panel shows where it came from.
A pipeline that publishes the agent can set three metadata keys for the Skills panel
to show: `source_release` (the release name), `source_release_at` (ISO 8601 with an
offset) and `source_release_url` (an https page). Daimon ignores a bad time or URL.

Delivery is at least once. A process death mid-sync can repeat a step. Repeated
passes fetch the branch's current contents and converge. Delivery receipts
expire after 30 days, so a later replay creates one more safe pass.
