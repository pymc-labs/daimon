# Switch day

Move one workspace from an old tool server to a signed receiver during an
announced outage.

Rehearse the switch and rollback on staging with the same release and inputs.
Set `DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS` to `true` for the rehearsal and
`false` in production unless the production owner approves enabling it.

Before registering the receiver in production, deploy a release that includes
the [signed receiver on the session connector route](https://github.com/pymc-labs/daimon/pull/2242).
Use the same release requirement for rollback.

After upgrading to [read-only shared memory in private chats](https://github.com/pymc-labs/daimon/pull/2251),
the next message in an open Claude private chat with writable shared memory
replaces its session once and carries over recent text.

<!-- knowledge: web -->
The same memory upgrade applies to web chats. Web chats receive no signed
receiver tools.
<!-- /knowledge -->

## Prepare the inputs

Use a private working directory on a persistent mount. Set these variables in the command shell.

| Variable | Value |
| --- | --- |
| `TENANT` | Workspace UUID |
| `SOURCE` | Old server name |
| `RECEIVER` | Name of the new signed receiver |
| `TOOLS` | Reviewed tool list |
| `POLICY` | Approved permissions file |
| `CONVERTED` | New path for the converted permissions file |
| `APPROVER` | Person who approved the permissions |
| `NAMES` | Reviewed names file in JSON |
| `LINKS` | Final account-link export |

Discord gets the signed receiver tools. Teams and Slack keep their own packs
and lose the old server's tools when its connection is removed.

- Review every saved routine and watch that uses the old server. Settle the
  ones that depend on a personal account or have no owner.
- Make sure every staff member belongs to a Space that lists the receiver.
  Private Discord chats refuse company data reads for people without that
  membership.
- Routines on OpenAI or Gemini agents cannot read from the receiver. Review
  those routines before the switch.
- Supported room writes require a person's approval. Private chats allow
  only Gmail drafts. Writes with private approval cards are unavailable, so
  Drive sharing through Daimon stops when you switch. Update saved
  instructions and name affected tools in the outage announcement.
- Gmail drafts are available in live Claude Discord DMs. Declare
  `google_mail_draft` as a write and allow it in policy. The person needs a
  verified company address from step 14 and Google enabled in a member Space.
  Configure Gmail delegation with `gmail.compose`.
- Check the [Rooms with outside people](outside-people.md) setting. With the
  setting Off or Report only, an answer may still be posted if the room opens
  to outsiders during a read. Set it to On to apply the room's audience check
  when Daimon posts.
- Settle references to an old tool that became several new ones. Every saved
  instruction must still name the action it means.
- Rehearse steps 8 and 10 in order. Settle every block, clash and item that needs review.
  A saved rule or switched-off tool without a reviewed mapping stops the move.
  A switched-off tool explicitly marked as gone can be removed.
- Remove the old server from the deployment's default agent files. A default
  that still names it attaches it again at the next start.
- Review the [receiver registration requirements](mcp-servers.md#prepare-and-check-a-signed-receiver)
  and finish its information-protection checks.

Stop on a failed command, incomplete list or unexpected change, except for the
recorded rewording skips described below. Keep the outage in effect until you
know the cause.

Use the new server's operator guide for its commands.

## Prepare both registrations and review access

<!-- step registration -->
### 1. Check the new registration

Load the reviewed configuration with both registrations in the environment
where you run the `daimon` commands. Steps 10 and 11 need both too, because the
move reads the old server's address from its registration. The running
deployment gets the receiver declaration in step 15.

The receiver declaration must serve one workspace and list every agent that
moves. Each listed name must match exactly one active agent in that workspace.

```bash
daimon mcp identity-check-tools "$RECEIVER" "$TOOLS"
```

Require an exact match.

<!-- step convert -->
### 2. Convert the permissions file

```bash
daimon spaces convert "$POLICY" --server "$RECEIVER" --output "$CONVERTED"
```

Approve the converted file before switch day. Review
[room pins and tool rules](permissions.md#rooms-pinned-to-a-space).

<!-- step report-only -->
### 3. Collect Discord facts and review access

With Discord running, record the Spaces setting and set it to Report only.
Wait for fresh Discord facts.

```bash
daimon features set spaces shadow --tenant "$TENANT"
```

<!-- step check-policy -->
```bash
daimon spaces check "$CONVERTED" --tenant "$TENANT" --full
```

Review access changes and look for **fits** under **Data server fit** in each
room that should use the server. If facts are incomplete, wait for a fresh
publish and rerun. Keep the approved file, proposed digest and
**What apply would change** list.

## Procedure

<!-- step announce -->
### 4. Announce downtime

Tell people when the outage starts and which work it can interrupt. Check the outcome of
any interrupted write before sending it again.

For room data, type a bot @mention in a fresh message. Reply pings, role mentions, buttons,
edits and forum starters do not count. Repeat a queued mention when the bot is free.
After moving a room into or out of a pinned Space, start new threads there.

Pause deploys through acceptance or rollback. Pause new work and let deliveries
and approval cards finish. Handle room-set moves in step 8 with services stopped.

Save and detach the old server connections on OpenAI and Gemini agents before
shutting down. Any such connection blocks the preview in step 10 and the move.

<!-- knowledge: web -->
In the agent editor, select the old data server and choose **Disconnect**.
For a plain MCP server, choose **Remove server**, then review and apply the draft.
<!-- /knowledge -->

<!-- step stop -->
### 5. Stop the deployment

For container deployments, start a command container with the same image and
settings, including database and provider access. Use an idle entrypoint like
`sleep`. Mount the private working directory and run the outage's `daimon`
commands there.

Stop all bots, APIs, relay processes, schedulers and background jobs, and the
new server and its sync jobs. Keep the database running.

The move and undo refuse while a process lock, active conversation or long
job remains. Check services that hold no database lock yourself. After a hard
stop, wait for conversation and job leases to expire.

<!-- step backup -->
### 6. Take the final backup

Set `STAMP` to a fresh timestamp for bundled Postgres. Run
`docker compose --profile backup run --rm backup backup "/backups/$STAMP"`.
Verify the dump and checksum, then record the path.
[Local backup procedure](operations.md#create-a-backup).

Take an on-demand backup for managed Postgres. On Cloud SQL, run
`gcloud sql backups create --instance "$INSTANCE"` with the instance name.
Confirm success and save the backup ID.
[Cloud SQL backup procedure](https://docs.cloud.google.com/sql/docs/postgres/backup-recovery/manage-standard-backups).

<!-- step exports -->
### 7. Take the final exports

Confirm the approved exports are complete. Save the account-link export at
`LINKS`.

<!-- step apply-policy -->
### 8. Store the reviewed permissions

Keep Spaces in Report only and Discord stopped. Expect "Daimon holds no fresh
Discord facts for this workspace" in `spaces check` and `spaces apply`.

For each room moving out of an agent's room set, set `ROOM_ID` and record
the agent pin as `PINNED_AGENT`.

```bash
daimon config --tenant "$TENANT" get --scope "channel:$ROOM_ID"
daimon agents --tenant "$TENANT" tool-rules list "$PINNED_AGENT"
```

Stop if the list shows `deny` or `ask` and review what the move would drop.
Unpin each affected room before apply.

```bash
daimon config --tenant "$TENANT" unset agent_name --scope "channel:$ROOM_ID"
```

Run the check from step 3 again. Stop if the file, proposed digest or change
list differs from the approved version. Set `BASE` to the value from this check.

```bash
daimon spaces apply "$CONVERTED" --tenant "$TENANT" --base "$BASE" --stage-only --why "Scheduled server replacement" --approved-by "$APPROVER"
```

Restore every pin even if apply is refused. An unpinned room uses the default
agent while services run.

```bash
daimon config --tenant "$TENANT" set "agent_name=$PINNED_AGENT" --scope "channel:$ROOM_ID"
daimon config --tenant "$TENANT" get --scope "channel:$ROOM_ID"
daimon spaces check "$CONVERTED" --tenant "$TENANT" --full
```

Before restarting, verify each pin and the check's answering-agent line.

<!-- step enable-spaces -->
### 9. Turn on Spaces

```bash
daimon features set spaces on --tenant "$TENANT"
```

<!-- step preview -->
### 10. Review the agent move

Preview after step 8, even with Spaces in Report only.

```bash
daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES" --dry-run
```

Repeat `--from` for each old server. Review the fresh-thread preview.
Exit 1 requires review.

- Allowances and restrictions become ordinary saved rules for the receiver.
  When two old tools become one, the stricter rule wins.
- A tool switched off on the agent becomes a `deny` rule. When the old
  connection was off by default, every listed tool that was not switched on
  gets one. A merged tool stays on if an old connection explicitly switched on
  one of its old names and none switched one off by name. Review each tool
  added to the receiver's list because it starts on.
- The preview checks whether a saved restriction or switched-off tool would lose
  effect in any place the agent can run.
- A read with a saved `ask` rule is refused by the receiver, which has no
  approval step for reads. Clear that rule first if people need the read.
- This command moves Claude agents. OpenAI and Gemini agents can use receivers
  for company reads in Discord. Manage their saved connections separately.

<!-- step apply-swap -->
### 11. Move the agents

```bash
daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES"
```

The command saves the agents to a private file in the working directory. Keep
each file it prints for undo and set `COPY` to its path. The command then saves
the rules, changes each agent and checks for remaining edits. Continue on
exit 0 with `Done` or `Nothing is left to move. Nothing was written.`

If it stops, keep everything stopped and run it again. It finishes what is left
and saves another file for those agents.

<!-- step scan -->
### 12. Check saved routine instructions

```bash
daimon cutover reword scan --tenant "$TENANT" --names "$NAMES"
```

Settle every item that needs a person.

<!-- step reword -->
### 13. Reword saved routines

```bash
daimon cutover reword install --tenant "$TENANT" --names "$NAMES"
```

Set `RUN` if the command prints a run ID. `Nothing to reword.` needs no
follow-up. Exit 1 with a recorded run and skipped places means there is work
to revisit. Record each skipped place and its reason. An unfinished run must
finish, a pending post must clear, and a changed prompt needs review before
you can reword it. Step 17 returns to the skipped places.

<!-- step import-links -->
### 14. Import account links

```bash
daimon cutover links import --tenant "$TENANT" --export "$LINKS"
```

Review conflicts and links that wait for an account. Do not replace an existing
link to make the totals match.

<!-- step start -->
### 15. Start for acceptance

Keep deploys paused and the outage in effect. Record the images and save the
configuration privately for rollback. With services stopped, apply both
reviewed registrations and refresh worker settings. If interrupted, restore
the configuration before retrying.

Optionally [disable memory](isolation.md#turn-memory-off-for-a-workspace).

Start the new server and check readiness before starting MCP. Recreate only
interactive workers on their recorded images. Skip the deploy refresh to keep
the scheduler stopped. Match names and digests in the MCP and Discord
`door.declaration` logs. Repoint incoming events as needed.

Once company data is available, the next eligible message in an open Discord
thread or private chat replaces the session once. The first reply can take
longer as Daimon carries over a summary and files, or recent text. Budget one
extra billed turn per person and conversation for each summarized session.

If a restart interrupts an answer in a Discord thread with a recorded
receiver session, Daimon shows a restart notice. Retry in the same thread.

<!-- step check -->
### 16. Check the working system

Wait for `bot_ready` and the server's `discord.audience.published` with
`raw_facts=true` before the first test question. If you see
`discord.audience.switch_unread`, watch for `discord.audience.switch_recovered`.

Use three test accounts with different access to the same data. Check a room
read and search that succeed, a refused room read and a private read refused
to a guest. Test one read each with OpenAI and Gemini, an approved room write,
an unsent Gmail draft in a Claude DM and incoming events.

Record and pause other enabled routines. Use
[`Run now`](routines.md#who-may-do-what) or schedule an owner's private routine
and a room routine for the test window. Recreate the scheduler on its
recorded image with the refreshed settings. Match its `door.declaration` log
to MCP and Discord and verify both reads arrive.

After acceptance, stop affected services, remove the old registration and
refresh settings. Recreate workers on their recorded images. Resume routines
and confirm worker progress before resuming deploys.

<!-- step finish-reword -->
### 17. Finish the skipped routines

After acceptance and restart, retry recorded skips whose causes have cleared.

```bash
daimon cutover reword install --tenant "$TENANT" --run "$RUN"
```

Repeat for any remaining skips once their causes clear. Skip this step when
step 13 recorded no skipped work.

<!-- step retire -->
### 18. Retire the old server

Retire it later, after acceptance and with a separate authorization.

## Undo the move

Use a release with the session connector route. Older releases can recover
answers without checking room access. Removing the declaration blocks receiver
calls and risks interrupting Gemini.

Pause deploys, stop services (step 5) and reconcile completed external writes.
In the command container, restore agents from step 11 files newest first.

<!-- step undo -->
```bash
daimon cutover swap-server --restore "$COPY"
```

The command names and skips agents edited after the move and exits 1.
Resolve skips before restarting.

Restore permissions, rules, routine prompts, approvals and account links from
step 6. Restore local Postgres into an empty database and repoint Daimon, or
follow your managed provider's procedure. Use targeted recovery after work
resumes. [Database restore steps](operations.md#restore-a-database).

Restore deployment and worker settings, event routes, Spaces and agent pins.
Use recorded images. Start MCP and workers that reattach OpenAI and Gemini.
Verify the old path, start remaining workers and resume deploys.

The next message in an open thread or private chat that cannot sign in to a
restored signed server replaces the session once, as step 15 describes.

Save files from Claude chats missing restored tools. Use `/new` in Discord DMs.
In threads Daimon started, [`/new`](direct-messages.md#settings-for-direct-messages)
resets on the next message when enabled.

For many chats, stop services before running `daimon sessions start-fresh --tenant "$TENANT"`.
It resets all live Claude chats in the workspace without unsaved files or carried
text and archives failed or timed-out workflow lanes. OpenAI and Gemini chats
are unaffected.
