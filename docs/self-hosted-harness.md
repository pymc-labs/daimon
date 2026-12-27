# Self-hosted harness

Run turns through a `daimon-harness/0` service that you operate, instead of
Anthropic, OpenAI or Gemini. See [model providers](providers.md) for how it
compares.

Each conversation gets its own persistent session. A self-hosted agent's
memory stays in Daimon's database.

## Start the harness with Compose

The harness starts with the stack once `.env` holds a key for a model gateway
such as OpenRouter. It needs Docker Engine 26 or newer. It holds the Docker
socket, which is root on the host, so without a key it never runs.

1. Fill in two lines of `.env`. Check that `DAIMON_MCP__PUBLIC_URL` is an HTTPS address your Docker host
   reaches, not the quickstart's `http://localhost:8765/mcp`.

   ```bash
   OPENROUTER_API_KEY=<your gateway key>
   DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY=<output of: openssl rand -hex 32>
   ```

   Older `.env` files also need this line from `.env.example`:

   ```bash
   COMPOSE_PROFILES=${OPENROUTER_API_KEY:+harness}
   ```

2. Start the stack with `docker compose up -d --build`.
3. Mention the bot in a channel. A team with no provider key has its default
   agents on the harness. Otherwise pick a self-hosted model with `/model` or
   the agent's panel.

Every team can use the harness. `--profile` on the command line replaces
`COMPOSE_PROFILES`, so name every profile you run there:
`COMPOSE_PROFILES=slack,${OPENROUTER_API_KEY:+harness}`.

Only the Compose services reach `http://harness:8088`, so plain HTTP is safe
there. For Azure OpenAI, set `AZURE_OPENAI_ENDPOINT` and
`AZURE_OPENAI_API_KEY` instead of the gateway key, with
`COMPOSE_PROFILES=harness` and
`DAIMON_SELFHOSTED__HARNESS_URL=http://harness:8088`.

## Connect Daimon to a harness

The address and the token connect every team. Set them on every Daimon service;
Compose does.

| Setting | Meaning |
| --- | --- |
| [`DAIMON_SELFHOSTED__HARNESS_URL`](configuration.md#daimon_selfhosted__harness_url) | The harness origin. HTTPS, unless plain HTTP is allowed. |
| `DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY` | The bearer token the harness checks; Compose passes it as `HARNESS_TOKEN`. |
| [`DAIMON_SELFHOSTED__ALLOW_INSECURE_HTTP`](configuration.md#daimon_selfhosted__allow_insecure_http) | Permit plain HTTP on internal names and private addresses. On in Compose. |
| [`DAIMON_SELFHOSTED__DEFAULT_MODEL`](configuration.md#daimon_selfhosted__default_model) | The `<provider>/<model>` new selections get. Unset, Daimon picks one the harness offers. |
| [`DAIMON_SELFHOSTED__SIDE_CALL_MODEL`](configuration.md#daimon_selfhosted__side_call_model) | For thread titles, reply checks and owner notices, billed like a reply. Default: the default model. |
| [`DAIMON_SELFHOSTED__INFRASTRUCTURE_USD`](configuration.md#daimon_selfhosted__infrastructure_usd) | Your audited cost per model request, added to each bill. Default 0. |
| [`DAIMON_SELFHOSTED__REPLY_LIMIT_USD`](configuration.md#daimon_selfhosted__reply_limit_usd) | The most one reply may spend. Default 0.50. |

A half-set or unreachable harness shows in the
[logs](operations.md): `selfhosted.harness_misconfigured`,
`selfhosted.catalog_refresh_failed` and the `selfhosted_harness` field of
`runtime.health`.

## Give one team its own harness

`daimon selfhosted init` stores a setup for one team: its own harness, default
model or limits, used instead of the settings above. Run it again to update in
place. It needs the database and the harness token, which it never prints or
stores.

On a team with no provider key it also seeds the default agents. On any other
team it leaves every agent as it is and adds one named `self-hosted`.

| Flag | Meaning |
| --- | --- |
| `--harness-url` | Required. The harness origin. |
| `--database-url` | Required unless `DAIMON_DATABASE__URL` is set. |
| `--tenant-id` | The team's ID. Optional when there is only one; with none, init makes the CLI's local team. |
| `--default-model`, `--side-call-model` | As the settings above. `--default-model` is optional when the harness offers one model. |
| `--agent <name>` | Repeatable. Moves that agent to the self-hosted backend on the default model, checked and audited like an admin's change. |
| `--infrastructure-usd`, `--reply-limit-usd` | As the settings above. |
| `--name` | Default `default`, or `self-hosted` on a team with a provider key. The environment takes the name `defaults/config.yaml` sets. |
| `--system-file` | Read the system prompt from a file. |
| `--auth-ref` | A variable name, never its value. Default `DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY`. |
| `--allow-insecure-http` | Permit HTTP on internal names and private addresses. |
| `--packages-note` | A free-text packages note kept with the environment. |

## Choose the models a workspace offers

A team offers every model its harness lists until an admin chooses some, in
chat (confirming the card) or, on Discord, from the CLI.

<!-- knowledge: web -->
In the web app, an admin picks them under Self-hosted models in the workspace settings,
from a searchable list of the harness's current models, or turns on All models.
<!-- /knowledge -->

```bash
daimon tenants backend-policy snapshot discord <guild-id> --actor-user <admin-user-id> --output before.json
daimon tenants backend-policy apply discord <guild-id> --actor-user <admin-user-id> --snapshot before.json --selfhosted-models 'openrouter/openai/*,local/qwen-coder' --yes
```

`*` matches any part of an id; `--selfhosted-models all` offers every model
again, and a list names at least one. A model off the list is never shown,
and a turn on it is refused. `--dry-run` previews a change. To undo, run
`revert` with `--snapshot` and `--expected-revision <applied-revision>`.
`daimon tenants access-policy set --clear`
keeps a list unless you add `--drop-selfhosted-models`.

## What a turn reads

1. The team's own setup, else the settings above: the harness origin, its token
   variable, the limits and the infrastructure cost. A harness token is only
   ever sent to its setup's origin.
2. The model list the harness serves, stored once per harness and refreshed
   every 15 minutes. A
   turn runs only on a listed model with a current price; a model gone from the
   list, or a price older than the catalog allows, is refused before any
   harness call. The price and listed abilities are frozen when the turn is
   admitted, so a change after that never reprices it. A turn omits an effort or
   search the model lacks, and the agent is told it has no search.

Set these on Daimon's side, in `.env`. Restrict the egress of a harness you
run outside Compose, since host checks cannot stop DNS rebinding.

| Setting | Meaning |
| --- | --- |
| `DAIMON_MCP__PUBLIC_URL`, `DAIMON_MCP__JWT_SECRET` | Required. Each turn passes the harness a token for Daimon's tools, bound to the asker and revoked when the turn ends. Use an HTTPS address reachable from the Docker host; the manager's proxy reaches it like any public address. Plain http works only on a loopback address, which only a harness outside Docker on the same host reaches; any other plain http address is refused. If it resolves to a private address, list it in `HARNESS_POOL_EGRESS_ALLOW`. |
| [`DAIMON_SELFHOSTED__MCP_CREDENTIAL_BINDINGS`](configuration.md#daimon_selfhosted__mcp_credential_bindings) | A JSON list of `{name, origin, tenants}` for third-party MCP credentials, which the harness holds as environment references named `HARNESS_MCP_CRED_*`. Set the harness's `HARNESS_MCP_CRED_BINDINGS` from the same source. |
| [`DAIMON_SELFHOSTED__SINGLE_TENANT`](configuration.md#daimon_selfhosted__single_tenant) | `true` allows wildcard credential bindings; leave it off on a shared install. |
| [`DAIMON_SELFHOSTED__MCP_ALLOWED_HTTP_HOSTS`](configuration.md#daimon_selfhosted__mcp_allowed_http_hosts) | Hosts allowed for credential-free HTTP MCP servers on private ranges; others are refused. |
| [`DAIMON_BILLING__SELFHOSTED_DAILY_MODEL_CAP_USD`](configuration.md#daimon_billing__selfhosted_daily_model_cap_usd) | What one team's turns on one model may cost in a day (20 USD). |
| [`DAIMON_PROVIDER_DAILY_CEILING_USD__SELFHOSTED`](configuration.md#daimon_provider_daily_ceiling_usd__selfhosted) | What all teams' self-hosted turns may cost in a day (200 USD). |

## How the pool works

The manager is the harness image run as `python -m daimon_harness pool`. It
serves the host's calls on port 8088 and starts one container per conversation
from its own image through the Docker socket. Each container keeps its
conversation's files and history in its own volume, which survives idle removal,
upgrades and restarts.

| Where | What it holds |
| --- | --- |
| The manager | The provider keys, the harness token, the pool secret, the model-list cache and the Docker socket. |
| A conversation container | A token for that conversation only. No provider key and no network interface. |

A container reaches the model only through the manager. The manager checks
the token, allows the provider's one model route, adds the key and logs one
line per request, never its body. A container may ask only for its turns'
models, and look up only its own costs. A container reaches the internet only
through the manager's proxy, which allows public addresses on ports 80 and 443.

The manager starts as root, then drops to an unprivileged user in the Docker
socket's group only. It refuses a socket of group 0, which it would keep.

These variables of the `harness` service tune it; set one in
`docker-compose.override.yml`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `HARNESS_POOL_MAX_RUNNING` | 4 | Containers that run at once. An idle one is removed to make room; if all are busy, a new reply waits up to 15 seconds for one, then says to try again in a minute. One still busy 15 minutes past its turns' deadlines counts as idle. |
| `HARNESS_POOL_SPARE` | 1 | Containers kept started for the next new conversations, so a first answer does not wait for one. Each holds nobody's data and counts as running, but gives way to a conversation. At least one place always stays without one. 0 turns this off. |
| `HARNESS_POOL_IDLE_S` | 900 | Seconds without a turn before a container is removed. The conversation resumes on its next message. |
| `HARNESS_POOL_MEMORY_MB`, `HARNESS_POOL_CPUS`, `HARNESS_POOL_PIDS` | 2048, 1, 512 | The limits of each container. |
| `HARNESS_DISK_MB` | 10240 | The most one conversation's files take on disk. |
| `HARNESS_POOL_KEEP_DAYS` | 30 | Days a conversation unused for that long is deleted with its volume. |
| `HARNESS_DAIMON_MCP_URL` | `DAIMON_MCP__PUBLIC_URL` | Optional. The only address a reply's token for Daimon's tools is sent to. When unset, it goes to the address Daimon names in the turn. |
| `HARNESS_POOL_EGRESS_ALLOW` | empty | Comma-separated `host:port` pairs a container may reach beyond public addresses. |
| `HARNESS_PROVIDERS_FILE` | unset | A file that adds or overrides providers. Mount it in the override file; name keys by variable, never inline. Set a model's output limit as `max_output_tokens` under `[[provider.model]]` or `[provider.defaults]`; without one, replies stop at 8,192 tokens, or 32,000 for a reasoning model. |
| `HARNESS_DEFAULT_PROVIDER` | the only provider | The provider a bare model id belongs to. |

### Name a gateway's search tool

A model searches the web only where its gateway
has a search tool, which you name in the providers file with a price per
search. Every model of the built-in `openrouter` provider searches, and agents use it
unless `tool.web_search` is off. For
another gateway:

```toml
[[provider]]
id = "acme"
api = "chat_completions"
base_url = "https://llm.example.com/v1"
key_env = "ACME_KEY"
web_search_tool = { type = "acme:web_search" }
web_search_price = "0.01"
```

`host_choice = true` lets people [choose hosts](model-hosts.md) the OpenRouter way.

## Know the limits

- **Models.** Anyone who may change a model can pick any model the workspace
  offers, with no operator grant.
  The setup's default fills in; a channel pin outranks the agent's.
- **Where it applies.** A shared thread is one session for everyone. Its
  connectors use only the agent's own sign-ins, and Daimon's tools run as each
  asker. A tool that needs approval, such as an `ask` rule, a connection's change or
  publishing, pauses for Daimon's Approve card. Replies run in the setup's
  environment, so a channel with limited readers needs open
  internet access.
- **Spend limit.** Each reply and side call checks the balance and limits
  first. A reply stops once its bill before markup, infrastructure included,
  passes the setup's reply limit, at its tool-call limit, or
  at the time limit other agents have there, 45 minutes by default. A
  [long job](long-jobs.md) stops at its own limit.
  The daily limits above stop a team's turns on one model, and
  all teams' turns, for the day.
- **Billing.** A request bills the gateway's reported cost (the listed rates, on a model not
  priced by report) plus infrastructure; a free model bills only
  infrastructure. A report above ten times what the listed rates allow bills
  that bound. Unreported requests bill an
  estimate; own keys add provider charges.
  [Billing](billing.md#what-is-metered) says when a gateway record replaces one.
- **Commands.** A command stops after 300 seconds, or its turn's limit, and at
  the turn's deadline. Its processes, background ones too, end with it.
- **Disk.** A conversation's files stay under `HARNESS_DISK_MB`. Over it,
  commands only read and delete; attachments are refused. A command or clone
  still writing stops within a second, plus two seconds per 100,000 files, as
  does one writing, even in the background, under 1 GiB free disk.
- **Connectors.** The agent's own connectors run through Daimon's relay, with
  the person's sign-in, and `github` with App tokens for that reply. The harness
  sees neither. A connector that fails leaves out only its own tools. The agent's working repo is cloned into `~/workspace/<owner>/<repo>`
  with an App token that ends with the reply. Only the harness holds it,
  so commands cannot read it. A server with a
  `credential_ref` is called directly with the operator's credential.
- **Skills.** Custom, channel, GitHub-synced and pinned library skills (copied
  once) stay in Daimon's catalog. A skill is up to 28 MiB and a reply's
  skills 56 MiB, unpacked; more is refused or left out. A skill is read only
  inside its workspace. Server skills are kept there too. Office skills are
  Daimon's open copies; skill settings apply.
- **Agent edits.** Edits reach an open thread's next message in the same
  session; a running reply finishes unchanged, a message sent meanwhile waits. A
  new environment, account scope or archived agent needs a new session, which
  keeps up to 20 MiB of working files within one account scope.
- **Unreadable conversations.** When the harness can't read just one conversation,
  a person's message 30 seconds to 10 minutes later moves it to a new session with
  its messages; unreadable files stay behind.
- **Files.** Attached files, and those moving with a conversation, are saved in `~/uploads`: up to 20 files, 10 MB each and 50 MB per
  message; a larger one stays a link. The agent's saved keys arrive as
  `~/.daimon/.env` unless `provider_keys_file` is off. Files saved in its
  `outputs` folder are attached to its reply, and again after a change. A file
  over 32 MB is not sent; the reply says so.

The pool adds these limits:

- **Root on the host.** Whoever takes over the manager is root on the host. Rootless Docker narrows it.
- **Public internet.** A container can send data to any public address
  on ports 80 and 443, or in names resolved by the host's DNS. Tools that ignore
  proxy variables, SSH git remotes and raw sockets get no network. A container
  holds 64 connections; idle ones close after five minutes. Unknown
  names are refused.
- **Shared host.** Containers share the kernel.
- **Restarts.** Stopping the manager removes every container and ends running
  replies as `restart`; waiting approvals survive. After a crash it
  keeps containers on its own image. A second manager refuses to start.
  Timers and watch reports due while it is away or full wait up to a day.
- **Backups.** Conversation volumes, `harness_data` and `harness_checkpoints`
  sit outside the Postgres backup. Checkpoints restore a conversation only
  when its volume is gone. A waiting approval then ends its reply: the next
  message starts afresh.

## Upgrade the harness

`docker compose up -d --build`, or a new image tag, restarts the manager.
Conversations resume on the new image.

An install set up before models came from the harness has three steps:

1. Run `daimon selfhosted init` again for each team it set up, so the setup
   names a model the harness lists.
2. Pick again any agent, conversation or channel pin saved with a model id that
   lacks its provider, such as a bare Azure deployment name. Its replies say
   the model is not offered until you pick `<provider>/<model>`.
3. Reach the harness with a bearer token, set as above. Entra
   sign-in, Foundry and session pools are not used.

Daimon ignores `selfhosted.loop` rows in the runtime file,
`DAIMON_SELFHOSTED__ADMISSION_ENABLED`,
`DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` and `DAIMON_BILLING__SELFHOSTED`,
and warns at startup. Turns already admitted settle at their old rates, and
earlier self-hosted usage counts as zero toward limits.

## Run the published image

Every tagged release is also published as `ghcr.io/pymc-labs/daimon-harness`
for amd64 and arm64. Set it in `docker-compose.override.yml` with the version you
run; the manager starts conversation containers from the same image.

```yaml
services:
  harness:
    image: ghcr.io/pymc-labs/daimon-harness:<version>
```

Then pull and start with `docker compose pull` and `docker compose up -d`. Leave out `--build`, which rebuilds
from your checkout under the same tag.

## Run one harness container

Without Compose, run the image as a single harness. Build it from the
repository root:

```bash
docker build -f apps/harness/Dockerfile -t daimon-harness .
```

The image holds NumPy, pandas, PyMC and PyMC-Marketing. Port 8088 serves
authenticated `/v0/*` requests. Use private ingress and a bearer token.

- **Credentials.** Supply `HARNESS_TOKEN`, `AZURE_OPENAI_ENDPOINT` and
  `AZURE_OPENAI_API_KEY`, or set `HARNESS_LOOP=pi` and a gateway key to serve
  every provider. Startup refuses file-backed credentials, certificate
  paths and tool-readable files on external mounts.
- **Storage.** Mount a persistent home at `/home/harness` and run one worker
  per home. Keep the image's tini as PID 1 in custom entrypoints.
- **Sessions.** The default `HARNESS_SESSION_MODE=single` binds the first
  session and answers other IDs with 409. In either mode, a `/proc` mounted
  with `hidepid` must add `gid=60002`, or startup refuses it. Multi-session mode
  needs `hidepid=2,gid=60002` process visibility and shared scratch directories,
  including `/tmp`, `/var/tmp` and `/dev/shm`, that tools cannot write; startup
  refuses it otherwise.
- **Checkpoints.** Ephemeral sandboxes need Blob checkpoints. Set
  `HARNESS_CHECKPOINT_ACCOUNT_URL` and `HARNESS_CHECKPOINT_CONTAINER` to an existing private container, grant the
  service identity Storage Blob Data Contributor, and use single-session mode.
  `HARNESS_CHECKPOINT_KEEP` defaults to three snapshots. Without one,
  a destroyed sandbox loses its files and history.

If a checkpoint fails or is damaged, the next turn says that
messages or files may be lost. Paid work is refused with a retryable error when
the write-ahead record cannot be saved. Variables and guarantees are in the
[harness README](https://github.com/pymc-labs/daimon/blob/main/apps/harness/README.md).

## Turn it off

The `selfhosted_harness` feature, on by default, is a deployment switch. Set
`DAIMON_FEATURES__SELFHOSTED_HARNESS=off` to stop offering self-hosted models
and refuse new self-hosted turns everywhere; stored setups and model lists stay.
To stop the manager too, empty `COMPOSE_PROFILES` and run `docker compose stop harness`.
