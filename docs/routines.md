# Routines

How to create and run a routine, and find its result and failures. Legacy: admins can
[move routines to workflows](workflows.md#routines-and-workflows), as
agent steps.

A routine is an [unattended](unattended.md) turn with a cron schedule, timezone,
agent and prompt. The scheduler runs it without a person and saves the last
1,000 characters of its final message. A GitHub App agent gets only baseline
repository grants.

A routine runs as the member who last changed its message, agent or target.
Such an edit moves the routine to that person and erases its saved output and
pending delivery. Pausing, resuming and deleting move nothing.

A routine may name a **destination**: a channel, a thread or the owner's
Discord DM. With one, Daimon posts the agent's full final reply and its
[generated files](#generated-files) there, unless the agent posted there
itself. Without one, the result is only recorded, and files stay in the
workspace.

A reminder ("remind me in two hours") is `schedule` with `at`, or `create_timer`.
It fires once, where it was set.

## Create a routine

`schedule` with `every` makes a routine; `schedules` lists, changes, pauses, runs or
removes it ([mcp-tools.md](mcp-tools.md#schedules)). Its `do`, `deliver` and `catch_up`
are the trigger, destination and catch-up policy. Older agents use
`create_routine`, `list_routines`, `get_routine`, `update_routine` (`enabled=False`
pauses) and `delete_routine`.

Ask the agent in chat ("every weekday at 9am, post the sales
numbers"), or use a panel:

- **Slack** `/routines` and **Teams** `routines` (in a 1:1 chat): workspace
  admins create and delete. The form's schedule field takes cron, such as
  `0 9 * * 1-5`.
- **Discord** `/routines` lists your routines, or all for an admin
  ([who may do what](#who-may-do-what)).
<!-- knowledge: web -->
- **Web app** Routines page: members manage their own, admins all. Changing one
  needs a linked chat account. **Run now** makes an active routine
  due at once. A member's new routine uses the channel's agent, the default
  direct message agent, or the web chat agent when it posts nowhere. Without
  one, Daimon uses the workspace default, then the installation default.
<!-- /knowledge -->

`daimon routines list --tenant TENANT_UUID` shows destinations and schedules.
`--provider` shows providers; `--to BACKEND` previews a switch.
`--texts FILE` saves prompts privately.
The CLI creates routines (`daimon routines create`), sets
[sandbox tools](unattended.md#opt-a-routine-into-sandbox-tools), checks
[owners' roles](admins.md#limit-an-agent-to-roles) and
[imports routines](imports.md#routines).

`--destination dm|channel|thread` (with `--destination-id`) runs the checks
below; `--dry-run` saves nothing. The operator may name any agent, counted as the
owner's own.

### Private jobs

| Task | What happens |
| --- | --- |
| Make one | In a Discord chat you started, ask to "make it a private job", or set `private=true` on `schedule` with `every` or on `create_routine`. Only the owner can do this. |
| Read | A private job can read the owner's mail, calendar, tasks, closed rooms, named document outlines, sheets and slide outlines. On Gemini it cannot read the owner's mail, calendar, tasks or documents. Shared jobs cannot use those personal reads. A shared job reporting to its owner's private chat can still read a room limited automatically if the owner can open it. A room an admin restricted needs a private job. |
| Deliver | A private job reports only to its owner's private chat. `schedule(private=true)` defaults there when `deliver` is omitted. |
| Switch | Use `schedules` with `action=change` and `set.private=true` or `false`, or ask to "make it a shared job" to restore shared delivery. |
| Limits | A private job cannot message others, change data or search the web. Slack, Teams and CLI create shared jobs only. |
| Problem | A private run explains a problem to its owner. Issues use `private_job_agent_elsewhere`, `private_job_provider_unsupported`, `private_job_agent_pinned`, `private_job_calls_unchecked`, `private_job_reports_elsewhere`, `private_job_chat_closed` or `private_job_chat_unavailable` (temporary) when its agent, the deployment, its delivery or its owner's chat prevents a run, and `private_job_unconfirmed` when Daimon could not confirm the run (run it again); the panel shows a plain sentence. Choose an agent that can run it or restore delivery to its owner's private chat. |

`schedule` and `create_routine` refuse a caller with no platform identity (a CLI-only
token), a bad timezone or cron expression, and an agent outside the tenant.

### Use a connection

A routine uses its owner's [connections](connections.md#use-connections-through-an-agent) only with their yes, which counts everywhere. If it is missing, Daimon asks them once, by private message.

### Set a destination

Set `destination_kind` and `destination_id` together on `create_routine` or
`update_routine`. Remove them with `update_routine(clear_destination=true)`.
Changing it drops a result pending for the old one. Before saving, the
tool checks that:

- the id has the platform's shape: a Slack thread is `<channel>:<ts>` and a
  Teams thread is `<channel>;messageid=<root>`;
- the channel exists in the caller's own server or workspace and Daimon can
  post there;
- the caller may post there themselves, by the same rules as `send_message`;
- the tenant's access policy does not protect it ([permissions.md](permissions.md)).

For the owner's DM, set `destination_kind="dm"` and leave out the id. Daimon
uses the caller's own Discord id, so nobody can send another person's routine to
their DM. Slack and Teams refuse it. A DM routine runs as a live DM turn and needs the server's DMs on and the agent's
[DM grant](direct-messages.md#choose-who-may-dm-which-agent) for the owner.

To make a destination mandatory, set
`DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION=true`
([configuration.md](configuration.md#daimon_mcp__require_routine_destination)).
A routine without one is then refused with a warning.

### Choose a catch-up policy

Set `catch_up_policy` on `create_routine` or `update_routine`:

- **`skip`** (default): a slot fires only if it is claimed within the freshness
  window, 15 minutes by default. Older slots roll forward without firing.
- **`run-once`**: after downtime, an overdue slot fires once whatever its age.
  Missed slots coalesce into that one run.

Slots that pass while the routine runs are skipped under either
policy. `get_routine` and `list_routines` show the latest skipped range and
reason (`stale` or `in_flight`).

On OpenAI, Gemini or a self-hosted harness a routine runs as an unattended reply, a DM routine as
the owner's private turn. On OpenAI it stops with `backend_unsupported` unless
sandbox tools are on. A routine into a thread runs on the provider that thread
kept. A thread destination with an unknown parent
channel stops with `routine_destination_parent_unknown`. Set the destination
again to record the parent.

## How the scheduler runs it

The scheduler is a separate process, `daimon-scheduler`. At boot it takes a
PostgreSQL advisory lock, and a second scheduler with that key exits
non-zero. Only the lock holder answers its liveness port, so a standby never
looks healthy.

Each tick, the scheduler:

1. Rolls forward stale slots and slots that came due while the routine ran.
2. Claims at most 20 due routines, stamping the run and computing the next
   slot in the same transaction.
3. Checks the spend allowance, then starts each run as an independent task.
4. Runs housekeeping, then sleeps.

The scheduler also runs [long jobs](long-jobs.md), cleans up
[compute sessions](compute.md) and sweeps
[usage](billing.md#balance-usage-and-recovery), each on its own loop.

The dispatcher limits concurrency and prevents overlap. A crash after a claim
can lose that run. `--once` drains one batch.

Shutdown cancels runs before releasing the lock. A returned slot can run
after restart within the `skip` window or at any age under `run-once`.

Once a session is bound, shutdown never resends that run’s input or alerts
the room. If the first save is unconfirmed, settlement tries once to fill
a missing finish for the same unchanged claim. An outage can leave it
missing. An interruption preserves an earlier error or sets
`last_error=scheduler_shutdown`.

Issues and owner DMs are best effort. Recovery adds no issue. Only a
confirmed repair can start the missed DM. Repeated interruptions and
interruptions during a failure streak send none.

## What a run does

A run is a session on chat's turn driver, not a chat turn: there is no thread binding,
continuity, handoff or dead-session recovery.

Nobody can click a confirmation, so tool calls follow the
[unattended rules](unattended.md#how-tool-calls-are-decided). Built-in sandbox
tools stay off unless an operator opts in.

A routine with a destination gets a short controls block before its prompt: its
id, schedule and destination, that nobody is watching, and that Daimon
posts the final reply unless the agent does. If the destination is
`writers: none`, the block says not to post there. Routine turns also
get unattended-run framing, which an agent can override with
[`context_fragments.routine`](defaults.md#add-invocation-context-fragments).

An owner-DM routine is skipped as `owner_busy` if the owner already has a DM turn
running. A routine in a channel shared with another organisation runs held to
that channel, with no DM fallback.

[Repository memory](context.md#what-it-holds) gives a routine the shared entries for its working
repository, and its tools refuse routine calls.

Each routine session is stamped like a turn in the channel it fires into, and
as private to its owner. A routine of a channel with limited readers is read
only from inside it, and no server admin reads a routine's transcript from the
hub.

### Read a whole period

A Discord run whose agent can read rooms can read all they said between two times, with
[`read_window`](workflows-advanced.md#read-a-chat-window). Chats and held routines
can't. Ask for a week or two: a huge answer fails, or needs file
tools to open.

A run into its owner's private messages also reads narrow rooms they can open.

## Delivery

A successful run queues its full result for the destination. If
the agent already posted there, or in a thread under that channel, the result is
skipped as `agent_posted`. Otherwise the chat adapter
posts it, in chunks that keep code fences intact. The post starts with `Result from
<agent>'s daily routine at 09:00 UTC:`. The Routine result header feature turns
that off for a workspace, agent, channel or routine.

Delivery is at most once and checks first:

- **Newest only.** An interruption keeps a queued result; a later one replaces it.
- **Creator first.** If the access policy cannot be read, or the creator may not
  invoke the agent (admins pass unless the admin bypass is off),
  nothing is sent anywhere.
- **Policy at post time.** A `writers: none` channel, a thread under one or a
  Discord channel in such a category is refused as `protected_channel`.
- **Only where the creator could post.** A creator who lost view or send access,
  or is not in a private channel, gets the result by direct message instead.
- **Live workspace only.** A channel in another server, or one that does not
  exist or is archived, is `destination_unavailable`.
- **Never silently nowhere.** When nobody may write in the destination, the
  result goes to the creator by DM, under the tenant's DM policy
  ([configuration.md](configuration.md#daimon_direct_message_policies)). If
  that is not allowed or fails, the result is dropped with the reason.
- **No broadcasts.** Mentions are disabled on Discord, and `<!channel>` stays
  literal on Slack. On Teams, a post also sends the creator one activity feed
  notice.
- **Never tag me.** Someone who opted out shows as a plain name and gets no
  Teams notice.

An expired claim or a raising poster is not retried, as it may have posted. A run with no final text, or a `NO_POST:` line, posts no text. With [agent identity](agent-identity.md) on, Slack and Discord post as
the agent. On Discord a reply to any delivered message starts a turn.

### Generated files

After a successful run, Daimon delivers up to ten of the session's output files
with the reply. Discord and Slack attach them, and a Teams
post says files are not supported there. A file over 200 MB or the
destination's limit (10 MB in a Discord DM) is named in text and stays in the
workspace. On OpenAI and Gemini the limit is 24 MB.

Files share the result's at-most-once claim, and each send rechecks the
destination and the owner's access. Changing the destination cancels pending
files. Failure notices never carry files.

## Timeouts

| Bound | Default |
| --- | --- |
| Per-turn ceiling | 45 minutes, or the `unattended_time_limit` feature (15 to 45 minutes) |
| `DAIMON_SCHEDULER__DISPATCH_TIMEOUT_S` | longest ceiling plus 300 s |
| `DAIMON_SCHEDULER__TICK_INTERVAL_S` | 30 s |
| `DAIMON_SCHEDULER__MAX_AGE_S` | 900 s |
| `DAIMON_SCHEDULER__MAX_CONCURRENT_FIRES` | 10 |
| Read timeout per call | 120 s; for Gemini, 15 minutes, with a status check every minute |

The ceiling covers session assembly and the run. The dispatch
timeout cannot be set below it. Settings are in [configuration.md](configuration.md#scheduler).

## Who may do what

| Action | MCP | Discord | Slack and Teams |
| --- | --- | --- | --- |
| create | a caller with a platform user identity, for the agent they are talking to or the one the destination answers with; any agent for an admin | by asking the agent; admins also in the panel | workspace admin only |
| list and read last output | admin or the creator | admin or the creator | admin or the creator |
| pause and resume | admin or the creator | admin or the creator | admin or the creator |
| delete | admin or the creator | admin or the creator, after a confirmation | admin or the creator |
| run now | admin or the creator | not offered | not offered |

Ownerless routines are admin-only, and a refusal reads as "not found".
A routine runs with its agent's repo, keys and connectors, so a member
may schedule only the agent they are talking to. Admins too need a role-gated
agent's roles.

In a `readers: own` channel, a routine of that channel's own agent is visible
and editable only from inside it. Each run re-checks the agent's rule at the
destination and skips a run that would cross the line (`own_agents_only`).

Operators can replace a prompt and keep the owner, destination and
[sandbox tools](unattended.md#opt-a-routine-into-sandbox-tools) opt-in:

```bash
daimon routines reword ROUTINE_ID --tenant TENANT_UUID --show > before.txt
daimon routines reword ROUTINE_ID --tenant TENANT_UUID --message-file after.txt
daimon routines reword ROUTINE_ID --tenant TENANT_UUID --message-file after.txt \
  --expect-sha256 SHA256 --expect-updated-at UPDATED_AT --reason "REASON"
```

Operators can switch a job's private delivery, pause it or resume it with
`daimon routines`. Each command previews until `--apply`; `private` accepts `--json`.

```bash
daimon routines private --tenant TENANT_UUID --routine ROUTINE_ID --on --apply
daimon routines private --tenant TENANT_UUID --routine ROUTINE_ID --off --apply
daimon routines disable --tenant TENANT_UUID --routine ROUTINE_ID --apply
daimon routines enable --tenant TENANT_UUID --routine ROUTINE_ID --apply
```

## When a run fails

A failed run waits for the next slot. Losing a [required role](admins.md#limit-an-agent-to-roles)
pauses the routine (`owner_lacks_agent_role`). Saving a failure clears
`last_result_tail`. Saving a success clears `last_error`.

The first failure in a streak can alert the channel or thread, with
delivery checks and DM fallback. Shutdown interruptions don’t count.
Owner DMs use a plain card for interruptions, reported problems, denied
admission and balance, cap or budget refusals. For eligible failures the
agent may write the DM. DM routines send only the owner notice.

A shared run that could not do its task calls `report_routine_problem`. Admins see it on Issues,
and its owner gets one best-effort DM until a run reports none.

Common `last_error` values include `invoker_not_allowed` (the creator was
removed from the allowlist), `access_policy_unreadable`, `balance_depleted`,
`cap_exceeded`, `channel_budget_exceeded`, `owner_lacks_agent_role`, `scheduler_shutdown`,
`timeout: exceeded <n>s`, and otherwise `<ExceptionType>: <message>` cut to 500
characters. A ceiling breach reads `TurnError: ceiling: ...`.

## Turn routines on

Routines fire only while the `scheduler` service runs. It will not boot without `DAIMON_MCP__JWT_SECRET` and
`DAIMON_MCP__PUBLIC_URL`
([JWT secret](configuration.md#daimon_mcp__jwt_secret),
[public URL](configuration.md#daimon_mcp__public_url)).

Four gates apply to every run: the invoker allowlist against the creator, the
credit balance, the owner's spend [allowance](billing.md#allowances) and a channel routine's
channel budget, checked last
([billing.md](billing.md#channel-budgets)). A refused run records the reason and fires at its next slot. On Discord each fire, and each delivery,
checks the creator's live membership, roles and admin permissions. Elsewhere
only the creator's stored admin role exempts them from the allowlist.
