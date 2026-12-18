# Self-hosted harness

Run turns through a `daimon-harness/0` service that you operate, instead of
Anthropic, OpenAI or Gemini. See [model providers](providers.md) for how it
compares and how a model is chosen.

Each caller gets a separate persistent session. Its memory is kept in Daimon's
own database, never at Anthropic.

## Start the harness with Compose

The `harness` profile runs a pool manager next to the other services. It needs
Docker Engine 26 or newer and a key for a model gateway such as OpenRouter. Run
step 3 only after the [quickstart](quickstart.md) stack is up and its bot has
joined a server, which creates the tenant.

1. Add two lines to `.env`. Generate the token yourself; Daimon sends it to
   the harness and the harness checks it.

   ```bash
   OPENROUTER_API_KEY=<your gateway key>
   DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY=<output of: openssl rand -hex 32>
   ```

2. Build and start the manager:

   ```bash
   docker compose --profile harness up -d
   ```

3. Connect a tenant. This reads the running harness's model list, so it comes
   after step 2. Name a model as `<provider>/<model>`, such as
   `openrouter/<vendor>/<model>`:

   ```bash
   docker compose run --rm init "daimon selfhosted init \
     --harness-url http://harness:8088 --allow-insecure-http \
     --default-model openrouter/<vendor>/<model>"
   ```

4. Mention the bot in a channel. A tenant with no provider key has its default
   agents on the harness, so it answers. Otherwise add `--agent <name>` to
   step 3, or pick a model with `/model` or the agent's panel.

Nothing else is merged by hand. The harness publishes no port, so only the
Compose services reach `http://harness:8088`. Plain HTTP is safe there, and
`--allow-insecure-http` permits it for internal names and private addresses
only. Add `--tenant-id <uuid>` when Daimon has more than one tenant. Azure
OpenAI works the same way: set `AZURE_OPENAI_ENDPOINT` and `AZURE_OPENAI_API_KEY`
instead of the gateway key.

## Connect Daimon to a harness

`daimon selfhosted init` stores an agent and an environment for a tenant. It
reads the harness's model list into the tenant's catalog and stores the setup. It
needs the database and the harness token, read from the variable named by
`--auth-ref`. It never prints or stores the token. Run it again to update in
place. Outside Compose the harness URL must be HTTPS.

On a tenant with no provider key it also seeds the default agents, so the
first message is answered. It ends with one line for each thing left to do.

| Flag | Meaning |
| --- | --- |
| `--harness-url` | Required. The harness origin. |
| `--database-url` | Required unless `DAIMON_DATABASE__URL` is set. |
| `--tenant-id` | The tenant. Optional when there is only one. |
| `--default-model` | The `<provider>/<model>` new selections get. Optional when the harness offers one model. |
| `--side-call-model` | The model for thread titles, reply checks and owner notices, billed like a reply. Default: `--default-model`. |
| `--agent <name>` | Repeatable. Moves that agent to the self-hosted backend on the default model, with the same offer check and audit entry as an admin's change. |
| `--infrastructure-usd` | Your audited cost per model request, added to each request's bill. Default 0. |
| `--reply-limit-usd` | The most one reply may spend, in whole cents. Default 0.50. |
| `--name`, `--environment-name` | Both default to `default`. |
| `--system-file` | Read the system prompt from a file. |
| `--auth-ref` | A variable name, never its value. Default `DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY`. |
| `--allow-insecure-http` | Permit HTTP on internal names and private addresses. |
| `--packages-note` | A free-text packages note kept with the environment. |

## Choose the models a workspace offers

A tenant offers every model its harness lists until an admin chooses some. An
admin asks Daimon in chat to set the self-hosted models and confirms the card. An
operator can set them for a Discord server from the CLI.

<!-- knowledge: web -->
In the web app, an admin picks them under Providers in the workspace settings,
from a searchable list of the harness's current models, or turns on All models.
<!-- /knowledge -->

```bash
daimon tenants backend-policy apply discord <guild-id> --actor-user <admin-user-id> --snapshot before.json --selfhosted-models 'openrouter/openai/*,local/qwen-coder' --yes
```

`*` matches any part of an id, and `--selfhosted-models all` offers every model
again. A model off the list is never shown or picked, and a turn on it is
refused, even for a pick saved earlier.

## What a turn reads

1. The tenant's setup, stored by `daimon selfhosted init`: the harness origin,
   its token variable, the agent and environment, and the infrastructure cost.
   A harness token is only ever sent to its setup's origin.
2. The model list the harness serves, refreshed into each tenant's catalog. A
   turn runs only on a listed model with a current price; a model gone from the
   list, or a price older than the catalog allows, is refused before any
   harness call. The price and listed abilities are frozen when the turn is
   admitted, so a later change never reprices it. A turn omits an effort or
   search the model lacks, and any search unattended.

Daimon's MCP public URL and JWT secret must be set. Each turn passes the
harness a caller-bound MCP token that is revoked when the turn ends. Daimon
sends that token only over HTTPS. A conversation reaches Daimon's tools at
`DAIMON_MCP__PUBLIC_URL` through the manager's proxy, like any public address,
so that address must be reachable from the host. If it resolves to a private
address from the host, list it in `HARNESS_POOL_EGRESS_ALLOW`.

Provide third-party MCP credentials to the harness as environment references. Wildcard MCP credential bindings need
`DAIMON_SELFHOSTED__SINGLE_TENANT=true`. Credential-free HTTP MCP servers on
private ranges are refused unless listed in
[`DAIMON_SELFHOSTED__MCP_ALLOWED_HTTP_HOSTS`](configuration.md#daimon_selfhosted__mcp_allowed_http_hosts).
Restrict the egress of a harness you run outside Compose, since host checks
cannot stop DNS rebinding.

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
line per request, never its body. A container may ask only for the models its
conversation's turns named, and look up the cost of its own requests only. A container reaches the internet only through
the manager's proxy, which allows public addresses on ports 80 and 443.

The manager starts as root, then drops to an unprivileged user that keeps only
the Docker socket's group. It refuses to start if that group is root (group 0),
since it would stay in group root after the drop. Give the socket its own
group, as a standard Linux install does.

These variables of the `harness` service tune it; set one in
`docker-compose.override.yml`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `HARNESS_POOL_MAX_RUNNING` | 4 | Containers that run at once. An idle one is removed to make room; if all are busy the call is refused with `pool_full`. One still busy 15 minutes past its turns' deadlines counts as idle. |
| `HARNESS_POOL_IDLE_S` | 900 | Seconds without a turn before a container is removed. The conversation resumes on its next message. |
| `HARNESS_POOL_MEMORY_MB`, `HARNESS_POOL_CPUS`, `HARNESS_POOL_PIDS` | 2048, 1, 512 | The limits of each container. |
| `HARNESS_POOL_KEEP_DAYS` | 30 | Days a conversation unused for that long is deleted with its volume. |
| `HARNESS_POOL_EGRESS_ALLOW` | empty | Comma-separated `host:port` pairs a container may reach beyond public addresses. |
| `HARNESS_PROVIDERS_FILE` | unset | A file that adds or overrides providers. Mount it in the override file; name keys by variable, never inline. |
| `HARNESS_DEFAULT_PROVIDER` | the only provider | The provider a bare model id belongs to. |

## Know the limits

- **Models.** Whoever may change an agent's model, a conversation's or a
  channel pin can pick any model the workspace offers, with no operator grant.
  With none named, the setup's default is used. A channel pin outranks the
  agent's.
- **Where it applies.** A shared thread is one session for everyone, without
  each person's own sign-ins. `ask` rules and publishing confirmations pause
  for Daimon's Approve card.
- **Spend limit.** Each reply and side call is checked against the balance
  and limits before it runs. A reply stops once its bill before markup,
  infrastructure included, passes the setup's reply limit, checked every few
  seconds. The setup's tool-call and time limits also bound it; a
  [long job's](long-jobs.md) own limit counts model cost only.
- **Billing.** A request is billed what the gateway reports, capped at the
  model's price when the turn was admitted, plus the infrastructure cost; a
  free model bills only that cost. A stopped request is billed what OpenRouter
  reports later; elsewhere it stays unknown. [Billing](billing.md#what-is-metered)
  has the rest.
- **Commands.** A command runs for 300 seconds at most, unless its turn sets
  another limit on a harness that lists `command_limit`, and never past the
  turn's deadline. Its CPU limit never stops it sooner. When the call ends,
  every process it started is killed, background ones included.
- **Connectors.** The agent's own connectors run through Daimon's relay, with
  the person's sign-in, and `github` with App tokens for that reply. The harness
  sees neither. The agent's working repo is cloned into `~/workspace/<owner>/<repo>`
  with an App token that ends with the reply. A server with a
  `credential_ref` keeps the operator's own credential and is called directly.
  Outside a shared thread, the harness asks the person about `ask` rules itself;
  Daimon trusts the operator's harness to have asked and runs the call.
- **Skills.** Custom skills, channel skills and new versions are kept in Daimon's
  own catalog, never uploaded to a provider. One skill is up to 28 MiB and a
  reply's skills together 56 MiB, unpacked; more is refused or left out with a
  notice. A skill is read only inside its workspace. Library and server skills
  stay Anthropic only.
- **Agent edits.** Editing an agent applies to an open thread at its next
  message, on the same harness session. A reply already running finishes on its
  old configuration, and a message sent meanwhile is told to wait. A different
  environment, account scope or archived agent needs a new session.
- **Files.** Files a person attaches, and the files of a conversation that moves
  here, are saved in `~/uploads`: up to 20 files, 10 MB each and 50 MB in all per
  message. A larger one stays a download link. The agent's saved keys arrive as
  `~/.daimon/.env`, unless the `provider_keys_file` feature is off. Files the agent saves in its
  `outputs` folder are attached to its reply, then removed from the harness. A file
  over 32 MB stays on the harness, and the reply says it was too large to attach.

The pool adds these limits:

- **Root on the host.** The manager can start containers, so anyone who takes it
  over is root on the host. Rootless Docker narrows this.
- **Public internet.** A container can send its own data to any public address
  on ports 80 and 443. It can also put data in names, which the manager looks
  up with the host's DNS. Tools that ignore proxy variables, SSH git remotes and
  raw sockets have no network. A container holds at most 64 connections at
  once, and one quiet both ways for five minutes is closed. A name that does
  not resolve is refused like a private one.
- **Shared host.** Containers share the kernel and the disk. Docker volumes have
  no quota, so keep Docker's data directory on its own filesystem. A tool cannot
  write a file over 256 MiB.
- **Restarts.** Stopping the manager removes every container and ends running
  replies with the reason `restart`. Conversations resume on the next message.
  Approvals that wait survive a restart. After a crash, the manager keeps the
  containers still running on its own image. A second manager in the same
  Compose project refuses to start.
- **Backups.** Conversation volumes, `harness_data` and `harness_checkpoints`
  are Docker volumes outside the Postgres backup. Checkpoints restore a
  conversation only when its volume is gone.

## Upgrade the harness

Nothing changes until you enable the profile. After that, `docker compose
--profile harness up -d --build`, or a new image tag, restarts the manager.
Running replies are interrupted and conversations resume on the new image.
A later `up -d` without `--profile harness` leaves the manager running, as with
the other profiles.

An install set up before models came from the harness has three steps:

1. Run `daimon selfhosted init` again for each tenant, so its model list and
   setup are read from the harness. It replaces the tenant's model catalog.
2. Pick again any agent, conversation or channel pin saved with a model id that
   lacks its provider, such as a bare Azure deployment name. Its replies say
   the model is not offered until you pick `<provider>/<model>`.
3. Reach the harness with a bearer token, set as in the steps above. Entra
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

Then pull and start with `docker compose --profile harness pull` and
`docker compose --profile harness up -d`. Leave out `--build`, which rebuilds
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
  per home. Keep the image's tini process as PID 1 in custom entrypoints.
- **Sessions.** The default `HARNESS_SESSION_MODE=single` binds the first
  session and answers other IDs with 409. In either mode, a `/proc` mounted
  with `hidepid` must add `gid=60002`, or startup refuses it. Multi-session mode
  needs `hidepid=2,gid=60002` process visibility and shared scratch directories,
  including `/tmp`, `/var/tmp` and `/dev/shm`, that tools cannot write. Startup
  refuses it otherwise.
- **Checkpoints.** Ephemeral sandboxes need Blob checkpoints. Set
  `HARNESS_CHECKPOINT_ACCOUNT_URL` and `HARNESS_CHECKPOINT_CONTAINER` to an existing private container, grant the
  service identity Storage Blob Data Contributor, and use single-session mode.
  `HARNESS_CHECKPOINT_KEEP` defaults to three snapshots. Without one,
  a destroyed sandbox loses its files and history.

If a checkpoint fails, the next turn posts a one-time notice that messages or
files may be lost. Paid work is refused with a retryable error when the
write-ahead record cannot be saved. Variables and guarantees are in the
[harness README](https://github.com/pymc-labs/daimon/blob/main/apps/harness/README.md).

## Turn it off

The `selfhosted_harness` feature, on by default, is a deployment switch. Set
`DAIMON_FEATURES__SELFHOSTED_HARNESS=off` to stop offering self-hosted models
and refuse new self-hosted turns everywhere; setups and catalogs stay stored.
