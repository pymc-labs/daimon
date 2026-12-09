# Operations

Run a Daimon deployment day to day: upgrade it, deploy without dropping
turns, and read its logs, audit trail and operator tokens. For
installation, see [self-hosting](self-hosting.md).

## Upgrade an installation

Check out the new release, pull or build the image, apply migrations, then
restart the services. Read the notes below for the releases they apply to.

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

When a worker stops, it refuses new mentions and waits up to 60 seconds for
turns in progress. After that it cancels what is left and allows five seconds
for cleanup. Cancelling ends only this process's delivery. The provider
session stays recoverable, not abandoned: the next process delivers the answer
if the session finished, or marks the card interrupted and stops the session.

In your Compose files, set `stop_grace_period: 90s` on Discord, Slack, Teams
and the scheduler. Recreate with a CLI timeout above that:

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

Wait until the new container answers its liveness port, then stop and remove
the old one with a 95-second timeout, and recreate the other services. Compose
numbers the new container one higher than the highest existing one, so do not
assume the name `daimon-discord-1`.

Only one process holds the Discord gateway. The new process starts fully, then
waits on a database lease. The old process keeps handling buttons for its
in-flight turns while it drains, then releases the lease, and the new process
connects at once. If the old process dies, the new one waits until its
heartbeat expires. Both processes must share the same database.

## Back up and recover

Back up the database, keys and file stores, restore them, move to another
Anthropic workspace and encrypt agent environment values: see
[Back up and recover](backups.md).

## Read the logs

Discord, Slack, Teams, the scheduler and MCP write one JSON line per record,
including records from libraries. `event` is the message. Each line has
`logger`, `level`, `severity`, `timestamp` and, for errors, a structured
`exception` list. After SIGTERM or SIGINT, lines also carry
`shutting_down: true`. Redaction applies to every line.

These events carry identifiers, counts and durations, never message text:

| `event` | Level | Fields |
| --- | --- | --- |
| `runtime.started` | info | `process`, `release`; once per process start |
| `runtime.health` | info | `process` and the window's measurements, every [`DAIMON_OBSERVABILITY__HEALTH_INTERVAL_S`](configuration.md#daimon_observability__health_interval_s) seconds |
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
the label for a per-provider count or alert. Lines logged while a chat or
routine turn's reply runs also carry `backend`, `profile` and `model`. It is
not logged for completed turns, stops the user asked for, model refusals,
admission refusals such as an empty balance, or missing setup.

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

Each authenticated MCP `tools/call` and `tools/list` request writes one
tenant-scoped audit row: tenant, account, platform user and agent identifiers,
tool name, time, outcome and a reason code. A registered token adds its kind
and `jti`. Arguments, messages, credentials, response bodies and error text
are never stored. Refusals from access rules record `authz:<reason>`.

```bash
daimon audit list <tenant-uuid> --since 2026-09-28T00:00:00Z --json
daimon audit prune <tenant-uuid>
```

`list` accepts `--limit` (1 to 1000), `--offset` and
`--account <account-uuid>`, which includes one person's rows in a privacy
export. Repeat per tenant for a person in several workspaces. It uses local
database access and is not an MCP tool.

Demo chat writes a read receipt for each call before it releases anything, in
`data.read_receipts` and `data.read_receipt_items`. A receipt holds no words,
and `released` does not mean the person saw it. Main's database login owns
these tables and can lift their protection. A process or database that dies
mid-call leaves no receipt and releases nothing.

The scheduler deletes audit rows and read receipts after
[`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](configuration.md#daimon_retention__security_audit_days)
(90 days); `daimon audit prune` deletes one tenant's audit rows. Erasure
clears a person's identifiers; tenant deletion removes its rows. Ordinary
updates and deletes are blocked against application mistakes.

## Set retention

Each [`DAIMON_RETENTION__*`](configuration.md#daimon_retention__security_audit_days)
setting is the age in days at which the scheduler deletes a record; `0` keeps it.
[How Daimon handles data](https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md) lists every record and its default; conversation history is a
[feature](features-limits.md#conversation-history-kept).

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

Self-hosted Azure metering needs deployment-to-model mappings and verified
rates in `DAIMON_BILLING__SELFHOSTED__DEPLOYMENTS` and
`DAIMON_BILLING__SELFHOSTED__MODELS`. See [billing](billing.md).
