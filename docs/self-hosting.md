# Self-hosting

Run Daimon in production with Docker Compose. Read this after the
[quickstart](quickstart.md) once the stack answers in Discord.

## Check the production settings

Set these before the first `docker compose` command: Compose refuses to start
without them.

- [`DAIMON_MCP__JWT_SECRET`](configuration.md#daimon_mcp__jwt_secret)
- [`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url), an
  address that Slack, GitHub and browsers can reach, not `localhost`
- `POSTGRES_PASSWORD`

Then check these:

- **Encryption keys.** [`DAIMON_CRYPTO__KEYS`](configuration.md#daimon_crypto__keys)
  encrypts agent keys, workspace tokens and connections' keys and sign-ins. During rotation, list
  keys newest first, comma-separated (`NEWKEY,OLDKEY`) or as a JSON list.
  Confirm the setup with `docker compose run --rm init "daimon crypto verify"`.
- **Database connections.** Each process opens up to
  [`DAIMON_DATABASE__POOL_SIZE`](configuration.md#daimon_database__pool_size)
  plus `DAIMON_DATABASE__MAX_OVERFLOW` connections. Discord, Slack, Teams and
  the scheduler each hold one more. Count every worker and MCP instance against
  the Postgres limit.
<!-- knowledge: web -->
- **Artifact page connections.** The web process adds
  [`DAIMON_WEB__ARTIFACT_DB_POOL_SIZE`](configuration.md#daimon_web__artifact_db_pool_size)
  for artifact pages, and holds one more for its process lock.
<!-- /knowledge -->
- **Operator alerts.** Set
  [`DAIMON_OPS__ALERT_WEBHOOK_URL`](configuration.md#daimon_ops__alert_webhook_url)
  to a private Discord webhook for alerts about installs, Stripe top-ups and
  Anthropic limits. Unset, no alerts are sent.
- **Agent names and avatars.** Off by default. See
  [agent identity](agent-identity.md) before enabling
  [`DAIMON_AGENT_IDENTITY__ENABLED`](configuration.md#daimon_agent_identity__enabled).
<!-- knowledge: web -->
- **Reverse proxy.** The web process trusts `X-Forwarded-For` only from
  [`DAIMON_WEB__FORWARDED_ALLOW_IPS`](configuration.md#daimon_web__forwarded_allow_ips),
  loopback by default. Set it to your proxy's address, so rate limits count
  each viewer, not the proxy.
<!-- /knowledge -->

Check `docker compose ps` after startup. Discord, Slack, Teams and the scheduler
report healthy when their local HTTP listeners respond. Check the service logs
for sign-in or connection failures even when the listener is healthy.

See [operations](operations.md) for Postgres backups and upgrades.

## Run a published image

Every tagged release is published as `ghcr.io/pymc-labs/daimon`. The application
services (`init`, `mcp`, `discord`, `slack`, `teams`, `scheduler`) run that one
image. The `harness` service has its own image, described in
[self-hosted harness](self-hosted-harness.md#run-the-published-image). Set the `image:` line for each in `docker-compose.override.yml`, which
Compose reads automatically:

```yaml
services:
  init:
    image: ghcr.io/pymc-labs/daimon:0.3.0
  mcp:
    image: ghcr.io/pymc-labs/daimon:0.3.0
  discord:
    image: ghcr.io/pymc-labs/daimon:0.3.0
  slack:
    image: ghcr.io/pymc-labs/daimon:0.3.0
  teams:
    image: ghcr.io/pymc-labs/daimon:0.3.0
  scheduler:
    image: ghcr.io/pymc-labs/daimon:0.3.0
```

<!-- knowledge: web -->
The `web` service runs the same image:

```yaml
services:
  web:
    image: ghcr.io/pymc-labs/daimon:0.3.0
```
<!-- /knowledge -->

Then pull and start:

```bash
docker compose pull && docker compose up -d
```

Drop `--build` from every later `up` command, including the Slack and Teams
profile commands. It rebuilds from your working tree under the same tag and
discards the pulled image.

The image ships code only. `init` seeds `defaults/` from your checkout, so
check out the matching tag first (`git checkout v0.3.0`). To upgrade, check out
the next tag, edit the override and run the two commands again, after the
[upgrade notes](operations.md#upgrade-an-installation).

## Start Slack and Teams

Slack and Teams run as Compose profiles. Setup is on their own pages:

```bash
docker compose --profile slack up -d
docker compose --profile teams up -d
```

`--profile` replaces the `COMPOSE_PROFILES` line of `.env`. To run them with the
[harness](self-hosted-harness.md#start-the-harness-with-compose), name them in that
line instead: `COMPOSE_PROFILES=slack,${OPENROUTER_API_KEY:+harness}`.

Add `--build` to either command only if you build from source. See
[Slack](slack.md) and [Microsoft Teams](teams.md).

## Run the processes by hand

Use this to run without Docker for the application processes. It needs
[`uv`](https://docs.astral.sh/uv/):

```bash
uv sync --all-extras --all-packages
docker compose up -d postgres
export DAIMON_DATABASE__URL=postgresql+asyncpg://daimon:<POSTGRES_PASSWORD>@localhost:5432/daimon
uv run alembic upgrade head
uv run daimon defaults apply
uv run python -m daimon.adapters.discord
uv run uvicorn daimon.adapters.mcp.server:create_mcp_app --factory --port 8765
uv run daimon-scheduler
```

Run each of the last three in its own terminal. The `export` is required: the
`alembic` CLI reads the shell environment and does not load `.env`. The MCP
server and the scheduler must run too. Start Slack and Teams the same way,
with `python -m daimon.adapters.slack` and `python -m daimon.adapters.teams`.

## Run several MCP instances

The MCP endpoint is stateless. It issues no session ID, and every request
carries its own token. Replicas need no sticky sessions behind a load
balancer, and a redeploy does not strand connected clients. The hourly limits
on notebook publishes and bundle uploads are kept in memory, so each replica
counts its own.

## Turn on optional services

Each of these is off until you set it up:

| Service | Needs | Page |
| --- | --- | --- |
| Watches | the `sidecar` and `watch-executor` services and their own database login | [Watches](watches.md) |
| Compute sessions | a Google Cloud project and a session service account, on the MCP service and scheduler, then the `compute` feature turned on | [Compute sessions](compute.md) |
| Long jobs | a tenant policy set by an admin | [Long jobs](long-jobs.md) |
| Repository memory | an import of existing memory, then a switch on every process | [Repository memory](context.md#what-it-holds) |
| Context providers | a binding per tenant and an HTTPS provider | [Context providers](context.md#bind-a-provider) |
| Lead intake | `daimon leads configure` and the encryption keys above | [Lead intake](lead-intake.md) |
| Cold Discord DMs | a DM agent named per server | [Direct messages](direct-messages.md) |
| Self-hosted harness | a gateway key and a token in `.env` | [Self-hosted harness](self-hosted-harness.md#start-the-harness-with-compose) |

Discord role and membership checks run in the scheduler, MCP service and web
app as well as the Discord service. Set `DAIMON_DISCORD__BOT_TOKEN` on all four
when you serve Discord. The bot must be able to read members, roles and server
details.

Keep the scheduler running even when no routine is due. It deletes expired
lead evidence, compute machines and watch evidence on its own schedule. It also
finishes account deletions: only the scheduler deletes a person's conversations
at Anthropic, and it retries any saved sign-ins and personal memories left there.

### Upgrade with private routine data

Two migrations need every old process stopped first:

- `0140_clear_legacy_routine_output` erases saved output on routines with no
  destination or channel. That output can draw on the owner's personal
  memory, and older versions showed it to admins. Stop the old scheduler, adapters and MCP service before applying it,
  or an old process can write it back. It cannot be undone.
- `0135_routine_dm_destination` adds DM destinations. Upgrade the scheduler
  and Discord service before anyone creates one. A downgrade is refused while
  DM routines exist.

Do not reset an uncertain routine DM delivery to pending by hand: delivery is
at most once.

### Remove the history store

Migration `0266_drop_history_store` drops the `history` schema with any copied chat, and
the `vector` extension unless something else uses it. If you run the copy worker, stop it
before you check out the release, since the new Compose file does not name it:

```bash
docker compose --profile history stop --timeout 30 history_sync
```

After the upgrade, `docker compose up -d --remove-orphans --timeout 95` deletes the stopped
container. Missed the stop? The old worker keeps running and, for each workspace it copied,
logs a failure every pass. If it holds a lock when `init` migrates, the migration fails
after 5 seconds and changes nothing. Run that `up` command: it removes the worker and
migrates again. No data is lost beyond the copied chat. Downgrading builds an empty store;
copied rows do not come back.

### Move agents' servers to connections

An outside server in an agent's definition becomes a [connection](connections.md) of the people who could ask that agent. An upgrade moves nothing: agents keep their servers until you start the move. Start it within days, and before the next release. Until then nobody can replace such a server's key, or sign in to it again or disconnect it on the agent. Whoever has to can add the server as a connection of their own.

The move needs [`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url).

1. Upgrade as usual.
2. Read what would move and who has to do something. This changes nothing. Keep what it prints: the move messages nobody, so tell those people yourself. A server marked `waits` stays with its agent until Daimon can tell who could ask it, at most 7 days:

    ```bash
    docker compose run --rm init "daimon connections move --dry-run"
    ```

3. Start the move, for one workspace with the `--tenant` the last step printed, or for all:

    ```bash
    docker compose run --rm init "daimon connections move"
    ```

The scheduler goes on each hour until nothing is left. An agent's next turn moves its servers too.

To go back to an older version:

1. If the move started, put the servers back. They stay until you start the move again. A sign-in or key changed after the move may have to be entered again.

    ```bash
    docker compose run --rm init "daimon connections move --undo"
    ```

2. Stop the services. The older version cannot start on a newer database, so take it back with this version, to the migration named in the older version's `packages/core/alembic/head.txt`. Connections added since the upgrade are lost:

    ```bash
    docker compose run --rm init "alembic downgrade <migration>"
    ```

3. Start the older version.

Who may use the connection follows from who could ask the agent on that day:

| Who could ask the agent | Who may use the connection |
| --- | --- |
| Everyone here | Everyone here |
| Named people, a role, or the readers of a channel it is kept to | The team members among them on that day, by name |
| Nobody can tell after 7 days, as where a list of people cannot be read to its end | Nobody until an admin shares it |

Nobody is asked before their first use of a moved connection. People can use a connection from any agent and, except on Teams, from their coding tools.

<!-- knowledge: web -->
In the web app, an admin or whoever added it shares it on the Connections tab.
<!-- /knowledge -->

A server that an agent used in channels people from outside read, and still answers in, becomes a connection with **People from outside** on. It is kept to every channel where that agent answered before and still answers, team channels included. A server of any other agent works anywhere, with that switch off.

The dry run lists each kept channel, and any channel left out because another agent answers there. An admin can add it.

Two agents that had one server with the same key, tool rules, people, switch and channels share one connection. Otherwise each agent gets its own, named after it. The agent goes on using the server's old name. A tool rule, a workflow step or an entry in [`unattended_writes`](configuration.md#daimon_tool_safety__unattended_writes) for that name still counts, and the strictest rule wins.

Routines, watches and workflows go on for the person they run for. One whose person may not use the connection, or never signed in where each person does, stops using it, and nobody is asked. The dry run lists it. A workflow that someone else starts by a mention cannot use the connection in that run.

Tools a server lists within 7 days keep what each could do before, and a tool that was off stays off. One it lists later, or changes, has [the level of any other tool](connections.md#say-what-each-tool-may-do). One that changes something then asks first in chat, and goes on in routines and workflows where `unattended_writes` or an admin's grant let it.

A [signed server](mcp-servers.md#let-a-server-verify-who-is-calling) with `connection` on its entry moves too, from each agent its `agents` list names. Keep that list until the move is done: it has no other effect on a connection.

These need a person:

- **A server on plain `http` that does not answer on `https`:** an admin adds it again once it has an `https` address.
- **A key Daimon holds no copy of:** an admin enters it again.
- **A sign-in Daimon holds no copy of:** the person signs in when the agent next needs it. The owner of a routine asks that agent for something from the server before its next run, and signs in.

## Store charts and artifacts

Hosted MCP clients receive bounded chart images directly from the Anthropic
Files API. This needs no bucket and is on by default.

To add short-lived presigned chart links, set
`DAIMON_ARTIFACTS__ENDPOINT_URL`, `DAIMON_ARTIFACTS__BUCKET`,
`DAIMON_ARTIFACTS__ACCESS_KEY_ID` and `DAIMON_ARTIFACTS__SECRET_ACCESS_KEY`
(see [configuration](configuration.md#daimon_artifacts__endpoint_url)). Charts
then go to a private artifact store, and `deliver_turn_charts` returns links.
Clients that run `start_turn` themselves can call `deliver_turn_charts` after
`get_my_session` reports `idle` or `terminated`.

- The default `s3` backend needs SigV4 and virtual-hosted-style addressing.
  Path-style-only endpoints, including default MinIO setups, are not
  supported.
- Objects stay private. Daimon never sets a public-read ACL.
- Link expiry does not delete objects. Set a bucket lifecycle rule for your
  retention period.

### Use Azure Blob Storage

Set this on the MCP service:

```bash
DAIMON_ARTIFACTS__BACKEND=azure_blob
DAIMON_ARTIFACTS__ENDPOINT_URL=https://<account>.blob.core.windows.net
DAIMON_ARTIFACTS__BUCKET=charts
DAIMON_ARTIFACTS__AZURE_CLIENT_ID=<user-assigned-managed-identity-client-id>
```

1. Create the private container named by `BUCKET` and disable anonymous blob
   access on the storage account.
2. Give the managed identity **Storage Blob Delegator** at storage-account
   scope. This lets it create user-delegation keys.
3. Give it **Storage Blob Data Contributor** on the charts container, or a
   custom container-scoped role with read and write but no delete.

`ENDPOINT_URL` must be the bare account URL, with no container path, query or
credentials. No account key or S3 credential is needed, and there is no
fallback to other Azure credentials. Links are HTTPS-only, read-only and last
`DAIMON_ARTIFACTS__URL_TTL_SECONDS` (default 600, maximum 86400). Expiry does
not delete the blob, so set an Azure Storage lifecycle policy. Downloads are
forced as attachments, and SVGs are served as `application/octet-stream`.

For local development with Azurite only, set
`DAIMON_ARTIFACTS__AZURE_CONNECTION_STRING` with a loopback `BlobEndpoint`
matching `ENDPOINT_URL`, such as `http://127.0.0.1:10000/devstoreaccount1`.
Never set it in Azure.

Notebook and report hosts keep their own data directories. These settings
select only the MCP chart store, which has no listing or deletion API.
`.env.example` lists the optional region, URL lifetime and image-embedding
settings.

## Deploy on Azure

The repository holds Bicep templates in `deploy/azure/` and an `azure.yaml`
for the Azure Developer CLI. They provision Container Apps for Discord, Teams,
MCP and the scheduler, plus a migration job, PostgreSQL, Key Vault, Blob
storage, a container registry, and optionally an Azure OpenAI deployment and
the Azure Bot for Teams. The templates are validated offline, and live
deployments are not verified end to end.

Deployment runs in stages: foundation, image publication and init, then the
serving apps. Endpoints are public (MCP can be kept private), and private networking is not
implemented. Parameters, commands, roles and limitations are in the
[Azure deployment guide](https://github.com/pymc-labs/daimon/blob/main/deploy/azure/README.md).

## Private jobs on Gemini

An older release refuses to start on `provider_private_jobs`, even when `off`.

1. Upgrade every Daimon service with `DAIMON_FEATURES__PROVIDER_PRIVATE_JOBS` unset.
2. Set it to `on` for all. Keep `host_call_gate` on.
3. Before a rollback, let running private jobs end and move their agents back to Claude:
   turning the feature off moves no agent.
4. Unset the variable, then start the older release.

## Connect more

- [Model providers](providers.md): OpenAI, Gemini and the self-hosted harness.
- [Slack](slack.md), [Microsoft Teams](teams.md), [GitHub](github.md).
- [MCP servers](mcp-servers.md) and the [Claude Code plugin](plugin.md).
