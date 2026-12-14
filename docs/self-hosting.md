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
  encrypts agent keys, workspace tokens and MCP tokens. During rotation, list
  keys newest first, comma-separated (`NEWKEY,OLDKEY`) or as a JSON list.
  Confirm the setup with `docker compose run --rm init "daimon crypto verify"`.
- **Database connections.** Each process opens up to
  [`DAIMON_DATABASE__POOL_SIZE`](configuration.md#daimon_database__pool_size)
  plus `DAIMON_DATABASE__MAX_OVERFLOW` connections. Count every worker and MCP
  instance against the Postgres limit.
- **Operator alerts.** Set
  [`DAIMON_OPS__ALERT_WEBHOOK_URL`](configuration.md#daimon_ops__alert_webhook_url)
  to a private Discord webhook for alerts about installs, Stripe top-ups and
  Anthropic limits. Unset, no alerts are sent.
- **Agent names and avatars.** Off by default. See
  [agent identity](agent-identity.md) before enabling
  [`DAIMON_AGENT_IDENTITY__ENABLED`](configuration.md#daimon_agent_identity__enabled).

Check `docker compose ps` after startup. Discord, Slack, Teams and the scheduler
report healthy when their local HTTP listeners respond. Check the service logs
for sign-in or connection failures even when the listener is healthy.

See [operations](operations.md) for Postgres backups and upgrades.

## Run a published image

Every tagged release is published as `ghcr.io/pymc-labs/daimon`. The application
services (`init`, `mcp`, `discord`, `slack`, `teams`, `scheduler`) run that one
image. Set the `image:` line for each in `docker-compose.override.yml`, which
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
the next tag, edit the override and run the two commands again.

## Start Slack and Teams

Slack and Teams run as Compose profiles. Setup is on their own pages:

```bash
docker compose --profile slack up -d
docker compose --profile teams up -d
```

Add `--build` to either command only if you build from source. See
[Slack](slack.md) and [Microsoft Teams](teams.md).

## Copy Discord chat for history search

The `history_sync` service copies Discord chat into Daimon's own history store. It copies a
server only while Spaces or the history search is Report only or On for it. People search
the copy only while the history search is On, through the MCP service's own login.

It copies text and announcement rooms the bot can read, with their public threads and
forum posts, archived ones included. It skips private threads, voice rooms and rooms the
access policy leaves out. Each pass goes on from where the last one stopped.

The copy follows Discord, with a delay. Each pass reads the last day of each room and active
thread again, a few pages at a time, so an edit or deletion there lands once that re-read
reaches it. Older messages and archived threads are read again only in a rolling round,
which takes many passes for a large room.

A room that is gone, or whose history the bot may not read, is hidden at once. Its copy is
removed when the next pass finds the same, and it is copied again whole once readable.
Erasing a person removes what they wrote and their mentions, and no later copy brings them
back.

1. As a database admin, create the store's roles. Each login needs a connection limit:

   ```sql
   CREATE ROLE definer NOLOGIN NOINHERIT;
   CREATE ROLE sync_writer LOGIN NOINHERIT CONNECTION LIMIT 5 PASSWORD '<password>';
   CREATE ROLE reader LOGIN NOINHERIT CONNECTION LIMIT 10 PASSWORD '<password>';
   CREATE ROLE replayer LOGIN NOINHERIT CONNECTION LIMIT 2 PASSWORD '<password>';
   ```

2. As the login that runs migrations, hand the store to them. It lists anything it could
   not set, with the statement to run:

   ```bash
   docker compose exec postgres psql -U daimon -d daimon -c 'SELECT history.settle();'
   ```

3. Set [`DAIMON_HISTORY_SYNC__DATABASE_URL`](configuration.md#daimon_history_sync__database_url)
   in `.env` to the `sync_writer` login, for example
   `postgresql+asyncpg://sync_writer:<password>@postgres:5432/daimon`.
4. Start the service:

   ```bash
   docker compose --profile history up -d
   ```

5. Set [`DAIMON_DATABASE__READER_URL`](configuration.md#daimon_database__reader_url) on the
   MCP service to the `reader` login, and restart it.

Without the first setting the service logs `history_sync.off` and copies nothing. Without
the second, a search says it isn't set up and the MCP service logs `history_search.off`.

Search shows a copied message only while the copy was read again from Discord recently
([`DAIMON_HISTORY_SEARCH__SEEN_WITHIN_MINUTES`](configuration.md#daimon_history_search__seen_within_minutes)).
It checks an older one with Discord first, within a few reads
([`DAIMON_HISTORY_SEARCH__DISCORD_CHECKS_PER_CALL`](configuration.md#daimon_history_search__discord_checks_per_call))
and seconds
([`DAIMON_HISTORY_SEARCH__DISCORD_CHECK_SECONDS`](configuration.md#daimon_history_search__discord_check_seconds))
per search. It leaves the message out if it is gone, changed or can't be checked, and leaves
out a whole room that Discord refuses. The pass limits are
[`DAIMON_HISTORY_SYNC__ROOM_PAGES_PER_PASS`](configuration.md#daimon_history_sync__room_pages_per_pass)
and
[`DAIMON_HISTORY_SYNC__WORKSPACE_PAGES_PER_PASS`](configuration.md#daimon_history_sync__workspace_pages_per_pass).
Without Docker, run `uv run python -m daimon.adapters.history_sync`.

### Search by meaning

Search matches words. With an OpenRouter key in
[`DAIMON_HISTORY_SEARCH__EMBEDDINGS_KEY`](configuration.md#daimon_history_search__embeddings_key)
on both services, it also finds messages by meaning, with the model
`perplexity/pplx-embed-v1-0.6b`. Without the key nothing is sent to OpenRouter.

The key sends chat to OpenRouter only for a server whose history search is Report only or
On. With history search Off nothing is sent, even while Spaces keeps the copy. The
`history_sync` service sends each copied stretch of chat: the room's name, the messages and
the names of attached files. It also sends each copied meeting part (its title and lines)
and company post (its article title and text). Each is cut at 8,000 characters and sent
again after an edit, a deletion or an erasure.

The MCP service sends the words of each search as the person typed them. It searches only
while history search is On.

Each pass sends at most
[`DAIMON_HISTORY_SYNC__EMBED_WINDOWS_PER_PASS`](configuration.md#daimon_history_sync__embed_windows_per_pass)
stretches per server, newest first, for at most
[`DAIMON_HISTORY_SYNC__EMBED_SECONDS_PER_PASS`](configuration.md#daimon_history_sync__embed_seconds_per_pass)
seconds. It runs beside the copy, so copying goes on while OpenRouter is slow.

When OpenRouter refuses a batch for its text, each stretch in it is sent again alone. A
stretch refused alone is skipped until its text changes, but only when another stretch of
that batch got through. A lone refused stretch, or a batch refused entirely, is tried again
next pass.

### Meetings

Search also finds meetings from the meeting recorder (Bluedot) in the collections a Space
holds. A recording in no collection shows only to its uploader and those it is shared with,
once the recorder opens it to them. Meetings are copied while history search
is Report only or On; with it Off, nothing calls the recorder and the next pass removes the
copy. From Report only, private recordings' text is stored and sent to the embedding
provider, though nothing shows until On.

The `history_sync` service reads the recorder with the workspace's sign-in, which an
operator saves. To move it and people's own from another system, stop it renewing them,
then run:

```bash
daimon cutover recorder import --tenant <id> --file <file> --dry-run  # sends nothing
daimon cutover recorder import --tenant <id> --file <file>
```

Each pass lists the meetings again, at most
[`DAIMON_HISTORY_SYNC__MEETING_PAGES_PER_PASS`](configuration.md#daimon_history_sync__meeting_pages_per_pass)
pages and
[`DAIMON_HISTORY_SYNC__MEETING_READS_PER_PASS`](configuration.md#daimon_history_sync__meeting_reads_per_pass)
meetings, rereading a copied meeting a day after its last read.

The sign-in's tokens go only to the recorder's own HTTPS hosts. When the recorder refuses it, copying
stops and `history_status` says so.

A meeting moved or made private leaves its old collection's search once the listing reads
its page; a deleted one, when the
next whole listing ends. A collection no Space holds leaves at once.

The recorder's webhook makes the next pass look for a changed meeting. Point it at
`https://<MCP host>/webhooks/meetings?workspace=<workspace id>`. Its signing secret comes
with the workspace's sign-in. The route answers only where history search is On.

At most 1,000 webhook notifications wait per workspace, each for at most 7 days; the listing
finds any dropped meetings.

### Company posts

Search also finds, everywhere, the public posts of the workspace's LinkedIn company page:
text, article title and publish time, never comments or reactions. History search
Off removes them and calls nothing.

Posts are copied once an admin saves the page's LinkedIn key in the workspace's Space or
one Space; keys for one page in several count as one. A key with its app's client ID,
client secret and refresh token renews on expiry or a 401. With keys for two pages, or one
needing a new sign-in, `history_status` says why.

Each pass reads at most
[`DAIMON_HISTORY_SYNC__POST_PAGES_PER_PASS`](configuration.md#daimon_history_sync__post_pages_per_pass)
pages of 100 posts; a new listing starts an hour after the last. It uses LinkedIn API
version
[`DAIMON_HISTORY_SYNC__POSTS_API_VERSION`](configuration.md#daimon_history_sync__posts_api_version).
Edits show when read; a private post leaves at once, a deleted one when the listing ends.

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
| Repository memory | an import of existing memory, then a switch on every process | [Repository memory](repo-memory.md) |
| Context providers | a binding per tenant and an HTTPS provider | [Context providers](context-providers.md) |
| Google site statistics | each workspace's statistics service account listed for it in `DAIMON_SITE_STATS_ACCOUNTS`, and the Service Account Token Creator role on that account for Daimon's Google identity | [Configuration](configuration.md#daimon_site_stats_accounts) |
| Drive files in history search | each workspace's reader service account and company domains in `DAIMON_GOOGLE_DELEGATION`, the Service Account Token Creator role on the reader for the Google identities of both the MCP server and the history copy worker, and domain-wide delegation of the reader's read-only scopes; a delegate account is optional and not used yet | [Configuration](configuration.md#daimon_google_delegation) |
| Lead intake | `daimon leads configure` and the encryption keys above | [Lead intake](lead-intake.md) |
| Cold Discord DMs | a DM agent named per server | [Direct messages](direct-messages.md) |
| Discord history copy | the `history_sync` service and its own database login | [Copy Discord chat](#copy-discord-chat-for-history-search) |

Discord role and membership checks run in the scheduler, MCP service and web
app as well as the Discord service. Set `DAIMON_DISCORD__BOT_TOKEN` on all four
when you serve Discord. The bot must be able to read members, roles and server
details.

Keep the scheduler running even when no routine is due. It deletes expired
lead evidence, compute machines and watch evidence on its own schedule.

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

## Connect more

- [Model providers](providers.md): OpenAI, Gemini and the self-hosted harness.
- [Slack](slack.md), [Microsoft Teams](teams.md), [GitHub](github.md).
- [MCP servers](mcp-servers.md) and the [Claude Code plugin](plugin.md).
