# Operations

[Back up](#create-a-backup) before upgrading. For installation, see [Self-hosting](self-hosting.md).

## Upgrade an installation

[Back up](#create-a-backup), review [routine migrations](self-hosting.md#upgrade-with-private-routine-data),
[the history store's removal](self-hosting.md#remove-the-history-store) and the notes below, then check out the release. Keep your Compose project and
Postgres volume. `init` migrates the database before workers start.

| Installation | Upgrade |
| --- | --- |
| [Published images](self-hosting.md#run-a-published-image) | Update the override. Use the same profiles when pulling and starting the stack. |
| Source build without profiles | Run the first command below. |
| Source build with profiles | The second command includes Slack. Repeat `--profile` for each profile you use. Omitting a profile leaves its old containers running. |

```bash
docker compose up --build -d --timeout 95
```

```bash
docker compose --profile slack up --build -d --timeout 95
```

`daimon smoke` verifies an Anthropic deployment: it provisions a dedicated
smoke tenant, runs one billed turn and exits non-zero unless it was metered.

Every adapter and MCP process must run a timer-aware build before timers are
created. Apply migration `0029_feat084_timers` first, then update every
Discord, Slack and MCP process, and only then let agents create timers. An
older process fails to load a batch that contains a timer row. Downgrading
that migration deletes every timer row.

### Re-mint tokens without a registry entry

The MCP server admits only credentials with a live registry entry. Re-mint any
old CLI or MCP-client token that lacks a `jti` with `daimon mcp mint-token`,
and replace it in the clients that use it. Use the agent and operator mint
commands for those credential types. Treat command output as a credential.

Chat credentials renew on session reuse and on agent-chat or hub
continuation. A turn that started with an older credential can lose MCP access
if the verifier is upgraded before the processes that mint credentials. Use a
staged upgrade to keep such turns alive.

### Stage the MCP upgrade

1. Apply migrations. Deploy the updated MCP service first. For this rollout
   only, set
   [`DAIMON_MCP__ALLOW_LEGACY_TOKENS=true`](configuration.md#daimon_mcp__allow_legacy_tokens)
   and
   [`DAIMON_MCP__LEGACY_TOKEN_CUTOFF`](configuration.md#daimon_mcp__legacy_token_cutoff)
   to a timezone-aware UTC deadline about five hours ahead. Only external,
   non-internal legacy credentials qualify. Replace any external callers with
   registered credentials before this step.
2. Update every process that mints credentials: platform workers, the
   scheduler, any separately installed CLI and notebook services. Note when
   worker refresh finishes and when the new MCP revision finishes deploying.
3. From the later of those two times, wait the 45-minute turn ceiling plus
   one minute, plus the old MCP revision's request timeout. Finish the wait
   before the deadline.
4. Set `DAIMON_MCP__ALLOW_LEGACY_TOKENS=false` on every MCP replica. After
   this, or once the deadline passes, every unregistered credential is refused.

Configuration refuses naive or invalid dates, deadlines more than six hours
ahead, and enabling compatibility without a deadline. A retry keeps the
original deadline. An expired deadline lets the service boot but stays strict.
Rolling back to old minters after strict admission is unsupported.

### Recover an interrupted rollout

If the rollout stops after the MCP update but before worker refresh, the
deadline still closes admission and old workers lose MCP access. Alert on the
failed rollout and on authentication failures, then finish the worker refresh.
If the deadline has expired, repair the minters and leave admission strict.
Never reset the window to hide an interrupted upgrade.

A provider or database error during credential renewal stops a continued turn
from sending. Check those dependencies and retry.

### Remove Fleet storage

Migration `0141_remove_fleet` drops the Fleet worker and run tables and the
`fleet_grant` column on agent backend revisions. It destroys Fleet run history
and grants and cannot be reversed. Back up that history first, stop the old
application and its background processes, then apply it. Old builds still need
those tables.

## Deploy without dropping turns

Compose gives workers 90 seconds to stop. They refuse new mentions, wait up
to 60 seconds for active turns, then cancel remaining deliveries. On restart
Daimon recovers finished answers or marks interrupted cards. Allow extra
time when recreating services.

```bash
docker compose up -d --remove-orphans --timeout 95
```

### Overlap Discord during a deploy

Stopping the Discord container first leaves the gateway closed for about 14
seconds, and a button or slash command used in that gap gets no response. To
avoid the gap, start the new container beside the old one:

```bash
docker compose up -d --no-deps --no-recreate --scale discord=2 discord
```

Wait for the replacement's liveness port, then stop and remove the old
container with a 95-second timeout. Check container names before stopping
one. Both must share a database. The replacement waits for the old process
to release its gateway lease after draining, or for its heartbeat to expire.

To catch missed mentions and replies, first run with replay off (the default)
for a full replay window to record handled messages. For example, after
five minutes set [`DAIMON_DISCORD__STARTUP_REPLAY_MINUTES=5`](configuration.md#daimon_discord__startup_replay_minutes)
and recreate Discord. Repeat the warm-up after running a version without
message receipts.

At startup, Daimon scans only channels and threads where it recorded activity
within that same window. With a five-minute window, it skips a channel last
used six minutes earlier. To cover more channels, choose a longer window
(up to 60 minutes) and warm up for the same length of time.

### Recover Discord messages after a restart

Normally a Discord message that was waiting when Daimon stopped, or that was
being answered when it crashed, can end without a word. Set
`DAIMON_FEATURES__DISCORD_MESSAGE_LIFECYCLE=on` and restart Discord to have
Daimon record how a message ends and try to tell the people it did not answer.
This is off by default and being tried out.

It covers mentions, and replies to Daimon, from the moment Daimon has stored
them until their progress card is up. That includes follow-ups that wait behind
a reply in their thread. A turn whose card is up, also one that waits for a free
slot, is not covered by this. There a restart leaves an answer that is already
shown, puts an answer that was finished but not shown onto the card, and marks
only the rest as interrupted. When the process stopped just as the card went
up, and the next one cannot look for it in that thread, the sender gets the
notice as well.

- The notice asks the person to send the message again and pings nobody. When
  the turn fails while Daimon runs, the notice is sent at once, into the thread
  if one is open already. If that does not work, the regular check for open
  messages tries again, also without a restart. The check always replies in
  public where the message was written; for a mention that was to open a
  thread, that is the parent channel.
- When the old process stopped cleanly, the notice comes about 30 seconds
  after the next one is connected to Discord; after a crash, about three
  minutes. With startup replay on it can wait up to five minutes longer, for
  the messages that replay may still answer. A long backlog takes longer.
- A notice is not certain. The check tries it for about 10 minutes, counted
  from when a check first sees the message, not from when it arrived. Before that it waits up to 10 minutes when it cannot tell
  whether it may post there. It does not post where a rule forbids it. In rare
  cases, such as a lost connection to Discord, the same notice appears twice.
- With startup replay on, the next process answers the messages that it finds
  inside the replay window and limits and can take over. It sends a notice for
  the rest: what is older, what a button sent, what the old process still
  counted as its own during the scan, and a follow-up that the reply before it
  may have read. That last notice says that Daimon is not sure.
- With replay off, a stop tries to send the notices for queued messages
  itself. What it does not manage is left for the next process.
- Daimon tries to keep chat mentions that arrive while it finishes its running
  turns for the next process. It tries to leave out those that a workflow may
  take, and in the last seconds of a stop it stores nothing any more.
- The waits that Daimon allows itself during a stop add up to 88 seconds.
  Closing the connection to Discord and giving it over come on top. Keep the
  95-second timeout above, and give other hosts at least as long.

Every Daimon process that reads these variables must run a release that has
this setting. An older one refuses to start while the variable is set, also
when it says `off`. Add it only after all of them are upgraded.

To go back to a release without this setting:

1. Turn it `off` and restart Discord. From then on no new message is recorded
   for recovery, and this release goes on sending the notices that are owed.
   This counts the messages that are still open:

   ```sql
   SELECT count(*) FROM discord_message_admissions
   WHERE handled IS FALSE
      OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'));
   ```

   Messages that are being handled right now count too. At 0 nobody is owed
   anything. Going back with a higher count is your choice to give up those
   notices: an older release sends none. No waiting time makes that safe, as a
   notice can still come long after the switch went off.
2. Remove the line for the setting from every Daimon process that shares the
   environment. `off` is not enough, as said above.
3. Start the older release.

Only one process at a time is connected to Discord. While an old and a new
release run side by side, both can end up waiting for the other. If neither has
connected after three minutes, restart the older one.

After you turn it off again, the next process still tries to send the notices
that were owed. Messages that arrive from then on are not recorded for recovery.

## Back up and recover

Use managed Postgres with point-in-time recovery in production. Set a recovery
point objective (acceptable data loss) and recovery time objective (acceptable
outage), then schedule and rehearse backups to meet them. Keep encrypted,
off-host copies, and record the application release and migration revision
with each recovery set. A dump on the database's own disk does not survive
disk loss.

### What to back up

| State | Preserve | Recovery |
| --- | --- | --- |
| Postgres | The whole database, including the Alembic revision. | Logical snapshot from the backup service below, or provider point-in-time recovery. Restore into a fresh database on the same major Postgres version and application release. Roles and grants are excluded. |
| Keys and configuration | Every active and historical `DAIMON_CRYPTO__KEYS` entry, signing secrets, OAuth and API credentials, `.env`, Compose overrides. | Keep in a separate encrypted secret store. A lost key makes its ciphertext unrecoverable. Restore keys before starting services. |
| Report and notebook hosts | Their data directories. | Stop writers, copy the directories with permissions, restore to the same paths. The main Compose file does not mount these hosts. |
| Media and artifact stores | Media directories and any artifact bucket. | Snapshot media. Enable bucket versioning independent of link expiry. Reissue expired links. |
| Managed Agents objects | Agents, environments, custom skill versions, memory contents. | `daimon backup platform-export`. Database IDs stay valid only in the original, intact workspace. |
| Session transcripts and disks | Held by the provider. | Not covered. Keep important deliverables in backed-up stores and start fresh sessions after a platform loss. |

Quiesce the adapters, scheduler, webhook ingestion and file hosts before you
capture a coordinated set, and stop active turns. The backup service saves
only Postgres.

### Create a backup

```bash
mkdir -p backups
chmod 700 backups
docker compose --profile backup run --rm backup backup /backups/<timestamp>
uv run daimon backup platform-export backups/platform-<timestamp>.zip
```

Use a new timestamp each time; existing destinations are never overwritten.
Set `DAIMON_BACKUP_DIR` for another host directory. No backup daemon runs, so
schedule the one-shot command yourself. A complete backup directory holds
`database.dump` and `SHA256SUMS`. A failed run can leave an incomplete
directory, so never use one without its checksum file and a restore test. The
checksum detects corruption, not tampering.

The platform export reads the workspace behind `DAIMON_ANTHROPIC__API_KEY` and
runs no model turns. Its private ZIP holds definitions with original IDs,
skill ZIPs and memory contents for every tenant in the workspace. It can
contain secret-bearing definitions, so restrict it like a database dump. It is
not replayable by `daimon defaults apply`. Use it to rebuild tenant objects by
hand and remap IDs. It excludes vault secrets, historic versions and
transcripts.

### Restore a database

Stop adapters and the scheduler. Restore a trusted backup to an empty database
using the Postgres 18 client image or matching local tools. Pass `PGHOST`,
`PGPORT`, `PGUSER`, `PGPASSWORD` and `PGDATABASE` through your secret store.

```bash
docker compose exec postgres sh -c 'createdb -U "$POSTGRES_USER" daimon_recovery'
docker compose --profile backup run --rm \
  -e PGDATABASE=daimon_recovery -e DAIMON_RESTORE_DATABASE=daimon_recovery \
  backup restore /backups/<timestamp>
```

With local client tools:

```bash
DAIMON_RESTORE_DATABASE="$PGDATABASE" sh scripts/backup/postgres.sh restore backups/<timestamp>
```

Restore checks the checksum and target name, refuses populated databases,
and runs in one transaction. Dumps contain executable SQL. Diagnose failures
before retrying.

Restore file stores and keys. Point Daimon at the recovered database. Before
starting services, void requests and open files that may have ended since
the backup.

```bash
daimon company-data app-changes off
```

Start the matching release. Check `alembic_version`, row counts, decryption,
platform IDs, and a sample of tenant, credential, routine and usage records
before enabling traffic. If you lost the original Managed Agents workspace,
rebuild its objects and remap IDs before resuming routines.

After services are running, you can turn changes from apps back on.

```bash
daimon company-data app-changes on
```

Rehearse with the disposable Postgres container in the recovery drill, then
with a real backup to check timing, external stores and keys.

```bash
sh scripts/backup/drill.sh
```

### Move to another Anthropic workspace

Managed Agents resources belong to one Anthropic workspace and cannot be
transferred. `daimon deployment move-workspace` copies the deployment's
agents, environments, skills and memory stores into the target workspace,
keeping each agent's version number, then rewrites the IDs the database
stores. Sessions stay behind; a thread's next message starts a successor. Set
`DAIMON_ANTHROPIC__LEGACY_API_KEY` to the old key so successors can read old
transcripts and privacy deletions still reach old sessions.

```bash
uv run daimon deployment move-workspace plan       # read-only
export DAIMON_MOVE_TARGET_ANTHROPIC_KEY=...        # a key of the target workspace
uv run daimon deployment move-workspace copy       # re-runnable while serving traffic
# stop every writer, then:
uv run daimon deployment move-workspace copy
uv run daimon deployment move-workspace rewrite --dry-run
uv run daimon deployment move-workspace rewrite
uv run daimon deployment move-workspace check
uv run daimon deployment move-workspace external-ids --output ids.json  # read-only
# a server in DAIMON_MCP_IDENTITY__SERVERS knows agents by their old UUIDs:
# re-point each with ids.json (`external-ids --undo` after `rewrite --undo`),
# and replace any agent UUID in a server's `agents` list; `rewrite` prints each one
# switch DAIMON_ANTHROPIC__API_KEY to the target key and start the release
```

`rewrite` runs in one transaction and commits only when no old ID is left.
`rewrite --undo` restores the old IDs while the old key is still in use;
after people use the new workspace, fix forward. `copy` refuses coordinator
agents and stops on any copy that misses its version. The old workspace is
never changed.

### Encrypt agent environment values

Agent environment values are encrypted with `DAIMON_CRYPTO__KEYS`. Without
keys the stack still starts and serves existing values, logs
`agent_env.encryption_keys_missing`, and refuses every agent key write.

```bash
docker compose run --rm init "daimon crypto verify"
docker compose run --rm init "daimon crypto encrypt-plaintext"
```

`verify` exits non-zero if keys are missing, any key is stored in plaintext,
or a stored key cannot be decrypted. It lists counts per tenant. After you add
keys to a deployment that stored values without them, restart every process
(MCP, Discord, Slack, Teams, scheduler), run `encrypt-plaintext`, then run
`verify` again. Setting keys alone does not rewrite existing values.

To rotate keys, put the new key first and keep the old ones. Retire an old key
only after `verify` shows nothing depends on it. Old backups can still hold
plaintext, so apply secret-retention controls to them.

Stop old application readers and writers before you upgrade through
`0028_agent_env_encryption`, because old readers cannot decode encrypted
values. The migration waits five seconds for a lock, so retry in a maintenance
window if a busy database fails it. To roll back, stop all processes and run
`alembic downgrade -1` with the original keys available.

## Read the logs

Replace `discord` with the affected service.

```bash
docker compose ps --all
docker compose logs init
docker compose logs --tail 100 discord
```

| Status | What to check |
| --- | --- |
| `init` exited with code 0 | Setup finished. Other exit codes block startup. Read its log, fix the error and rerun the upgrade. |
| Starting | Wait for the first successful health check. |
| Unhealthy | Repeated probes failed. Check the service log and configured port. |
| Healthy | The probe succeeded. Check the log for connection or sign-in errors if replies still fail. |

Discord, Slack, Teams, the scheduler and MCP write one JSON line per record,
including records from libraries. `event` is the message. Each line has
`process`, `logger`, `level`, `severity`, `timestamp` and, for errors, a
structured `exception` list. After SIGTERM or SIGINT, lines also carry
`shutting_down: true`. Redaction applies to every line.

These events carry identifiers, counts and durations, never message text:

| `event` | Level | Fields |
| --- | --- | --- |
| `runtime.started` | info | `process`, `release`; once per process start |
| `runtime.health` | info | `process` and the window's measurements, with `selfhosted_harness` (`off`, `not_set`, `set`, `ok` or what is wrong), every [`DAIMON_OBSERVABILITY__HEALTH_INTERVAL_S`](configuration.md#daimon_observability__health_interval_s) seconds |
| `selfhosted.harness_misconfigured` | warning | `process`, `problem`: `harness_url_missing` or `harness_token_missing`; once per process start |
| `selfhosted.catalog_refresh_failed` | warning | `teams`, `reason`; the scheduler could not read a harness's model list |
| `scheduler.tick_completed` | info | `duration_ms` of one check for due routines; at most once a minute |
| `scheduler.housekeeping_completed` | info | `duration_ms` of one clean-up pass; at most once a minute |
| `scheduler.github_sessions_completed` | info | `duration_ms` of one GitHub token pass over live sessions; at most once a minute |
| `turn.user_failure` | warning | `platform`, `reason`, `error_class`, `origin`, `backend`, `provider`, `release`, `turn_id`, `tenant_id`, `is_dm`, `agent_id`; once for a turn that ended without an answer |
| `turn.finished` | info | `tenant_id`, `platform`, `origin`, `reason`, `failed`, `is_dm`, `agent_id`, `duration_ms`, `recovered`, `tool_errors`; once per answered turn, so a failure rate has its denominator |
| `turn.shed` | warning | `tenant_id`, `reason`, `channel_id` or `path`; a turn turned away at a concurrency cap or a full queue |
| `routine.fire_failed` | warning | `tenant_id`, `routine_id`, `agent_id`, `reason`, `error_class`; a fire that did not start a turn. A benign skip logs `routine.fire_skipped` at info |
| `routine.finished` | info | `tenant_id`, `routine_id`, `agent_id`, `outcome`, `skip_reason`, `duration_ms`; once per fire |
| `routine.delivery_failed` | warning | `tenant_id`, `routine_id`, `status`, `note` or `error_type`; a result that could not be posted |
| `workflow.run.started` | info | `tenant_id`, `workflow_id`, `run_id`, `trigger`, `mode`; once per run |
| `workflow.run.ended` | info | `tenant_id`, `workflow_id`, `run_id`, `status`, `reason`, `mode`, `cost_usd`, `duration_s`; once per run |
| `workflow.step.failed` | info | `tenant_id`, `workflow_id`, `run_id`, `step`, `kind`, `error_class`, `mode`; a step that failed, with no inputs or outputs |
| `watch.poll_failed` | warning | `tenant_id`, `watch_id`, `kind`, `error_class`, `consecutive_errors`; info when the source was only busy or capped |
| `watch.paused_failing` | warning | `tenant_id`, `watch_id`, `consecutive_errors`; a watch paused after repeated errors |
| `wake.abandoned`, `wake.lease_lost`, `continuation.dispatch_failed`, `watch_report.dispatch_failed` | warning | `tenant_id`, `kind`, `thread_id` or `row_id`, `skip_reason` or `error_type`; a follow-up that will not run, shown on the Issues page as `wake.failed` |
| `turn.would_stall` | warning | `step_s`, `silent_s`, `frame_silent_s`, `tool_open`, `last_status`, `session_id`; once per step (5, 10, 15, 30 minutes) since the turn's provider last sent an event; usage-only frames do not count. Measurement only: it never ends a turn. `tool_open` false does not rule out an OpenAI provider-side tool, whose previews Daimon never sees; `last_status` is the last status Daimon read while the turn was quiet, not the current one |

`turn.user_failure` covers upstream errors, lost connections, the turn
ceiling, failed recovery and queue-full shedding. Its `backend` names the
backend and profile, such as `gemini/gemini.inline_reuse`, or `unknown`
when it fails before one is known. `provider` is its first part (`gemini`),
the label for a per-provider count or alert. It is not logged for completed
turns, stops the user asked for, model refusals, admission refusals such as
an empty balance, or missing setup. Its reason is `rate_limited` when the
provider was rate limited, or overloaded before the reply began. An overload
during a reply is `upstream`.

Lines logged while a chat or routine turn's reply runs also carry `backend`,
`profile` and `model`.

An uncaught exception is logged as `process.uncaught_exception` at critical.

`release` is the commit the image was built from, set by the `DAIMON_RELEASE`
build argument. An image built without it reports the package version.

## Read failures and warnings

Daimon records each failed answer, routine, delivery, watch, follow-up and bridged-tool call
once per issue, with no message content, and keeps it for
`DAIMON_OPS_EVENTS__RETENTION_DAYS` days. Admins can resolve or mute an issue by
asking an agent.

<!-- knowledge: web -->
Admins read the issues on the Overview and Issues pages of the web app, and can
resolve or mute them there.
<!-- /knowledge -->

The operator can use the command line:

```bash
daimon issues summary <tenant-uuid> [--period 1h|24h|7d|30d] [--json]
daimon issues list <tenant-uuid> [--since 24h] [--area routine] [--severity error] [--active] [--json]
daimon issues show <tenant-uuid> <fingerprint> [--events 50] [--json]
daimon issues resolve|mute|reopen <tenant-uuid> <fingerprint> [--account <member>]
```

A resolved issue returns as open when it happens again. A muted one stays hidden until
reopened. An operator token with the `issues:read` scope reads the same data through the
`get_ops_overview`, `list_issues` and `get_issue` tools.

The change commands record the `--account` member as the actor, or Daimon via the CLI
without one. An operator token never changes issues.

## Audit security events

Daimon queues events for authenticated MCP `tools/call` and `tools/list` requests.
Queue overflow or failed writes can leave gaps.

Events record tenant, account, platform user and agent identifiers,
tool name, time, outcome and reason code. A registered token adds its kind
and `jti`. Arguments, messages, credentials, response bodies and error text
are never stored. Refusals from access rules record `authz:<reason>`.
Mail-deciding steps' other calls record `unlisted_tool`.

```bash
daimon audit list <tenant-uuid> --since 2026-09-28T00:00:00Z --json
daimon audit prune <tenant-uuid>
```

`list` accepts `--limit` (1 to 1000), `--offset` and
`--account <account-uuid>`, which includes one person's rows in a privacy
export. Repeat per tenant for a person in several workspaces. It uses local
database access and is not an MCP tool.

The scheduler deletes audit rows after
[`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](configuration.md#daimon_retention__security_audit_days)
(90 days), or `daimon audit prune` for one tenant. Erasure
clears a person's identifiers; tenant deletion removes its rows. Database
triggers block ordinary updates and deletes against application mistakes.

## Set retention

Each [`DAIMON_RETENTION__*`](configuration.md#daimon_retention__security_audit_days)
setting is the age in days at which the scheduler deletes a record; `0` keeps it.
[How Daimon handles data](https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md) lists every record and its default; conversation history is a
[feature](features.md#conversation-history-kept).

Reports expire after [`DAIMON_REPORT__RETENTION_DAYS`](configuration.md#daimon_report__retention_days)
and notebooks at their expiry. Expire chart buckets, backups and logs within
the shortest age you promise users.

## Manage operator tokens

An operator token lets an external integration call a few MCP tools over `/mcp`
for one server admin. [Operator tokens](operator-tokens.md) covers minting,
scopes, renewal and revoking.

`daimon channels list <platform> <workspace-id> [--json]` prints the same
channel summary as `get_tenant_summary`, plus each channel's readers and
writers.

## Meter self-hosted harness usage

Self-hosted turns are priced from the model list the harness serves,
frozen at admission. Spend limits, allowances and summaries count each request
at the cost it billed, infrastructure included. See
[billing](billing.md#what-is-metered).
