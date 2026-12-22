# Switch day

Move one workspace from an old tool server to a signed receiver during an
announced outage.

Rehearse the entire switch, including rollback, on staging before switch day.
Use the same release, tool list, names and permissions files. Keep application
database query timeouts enabled for the rehearsal and for switch day.

This procedure starts with Spaces in Report only mode. Resolve existing Space settings before
using it on a workspace where Spaces is already on.

## Prepare the inputs

Keep the files in a private directory. Set these shell variables before the
outage.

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

During the rehearsal, verify signed reads in Discord DMs, rooms, owner-DM
routines and room routines. Check interactive reads on OpenAI and Gemini
agents separately from scheduled runs.

Existing Teams and Slack bots that use their own packs continue using those
packs after the switch. Teams and Slack agents that attach the company data
server return a clear refusal until their surfaces are enabled after the switch.

<!-- knowledge: web -->
Web agents that attach the company data server also return a clear refusal
until the web surface is enabled after the switch.
<!-- /knowledge -->

Finish this preparation before shutting down the deployment.

- Review every saved routine and watch that uses the old server. Settle the
  ones that depend on a personal account or have no owner.
- Make sure every staff member belongs to a Space that lists the receiver.
  Private Discord chats refuse company data reads for people without that
  membership.
- Routines on OpenAI or Gemini agents cannot read from the receiver. Review
  those routines before moving their agents.
- Check each receiver tool that changes data. It needs a person's approval in
  a Discord room and is unavailable in private chats, except for Gmail drafts.
  A tool whose approval would show private details is unavailable everywhere.
  Update saved instructions that use these tools and name them when you
  announce the outage.
- Check the [Rooms with outside people](outside-people.md) setting. With the
  setting Off or Report only, an answer may still be posted if the room opens
  to outsiders during a read. Set it to On to apply the room's audience check
  when Daimon posts.
- Settle references to an old tool that became several new ones. Every saved
  instruction must still name the action it means.
- During the staging rehearsal, run the preview in step 10 and settle every
  line that is blocked, clashes or needs review. A saved rule or a switched-off
  tool without a reviewed mapping stops the move. A switched-off tool explicitly
  marked as gone can be removed.
- Remove the old server from the deployment's default agent files. A default
  that still names it attaches it again at the next start.
- Review the [receiver registration requirements](mcp-servers.md#prepare-and-check-a-signed-receiver)
  and finish its information-protection checks.

Stop on a failed command, incomplete list or unexpected change, except for the
recorded rewording skips described below. Keep the outage in effect until you
know the cause.

The new server has its own operator guide. Where a step mentions the new
server, run that guide's commands.

## Prepare both registrations and review access

<!-- step registration -->
### 1. Check the new registration

Load the reviewed configuration with both registrations in the environment
where you run the `daimon` commands. Steps 10 and 11 need both too, because the
move reads the old server's address from its registration. The running
deployment gets the receiver declaration in step 15.

```bash
daimon mcp identity-check-tools "$RECEIVER" "$TOOLS"
```

Require an exact match.

<!-- step convert -->
### 2. Convert the permissions file

```bash
daimon spaces convert "$POLICY" --server "$RECEIVER" --output "$CONVERTED"
```

Review the converted file, its servers and every setting carried over.

<!-- step report-only -->
### 3. Collect Discord facts and review access

Set Spaces to Report only and wait for a fresh Discord facts refresh.

```bash
daimon features set spaces shadow --tenant "$TENANT"
```

<!-- step check-policy -->
```bash
daimon spaces check "$CONVERTED" --tenant "$TENANT" --full
```

Review every gain and loss of access. Set `BASE` to the value the check prints.
If the facts are incomplete, finish the refresh and run the check again before
the outage.

## Procedure

<!-- step announce -->
### 4. Announce downtime

Say when the outage starts and that running requests and jobs may be
interrupted. If a write was interrupted, find out what happened before anyone
sends it again.

<!-- step stop -->
### 5. Stop the deployment

Stop all bots, APIs, relay processes, schedulers and background jobs, and the
new server and its sync jobs. Keep the database running.

The move in step 11 refuses to run while the database shows a bot or scheduler
process, a running conversation or a long job. It cannot see an API, a relay or
the new server, so check those yourself. After a hard stop, wait a few
minutes for conversations and jobs to expire.

<!-- step backup -->
### 6. Take the final backup

Follow the [backup procedure](operations.md#create-a-backup). Verify that it
completed and record its location.

<!-- step exports -->
### 7. Take the final exports

Confirm that the approved exports are complete. Keep the account-link export at
the path named by `LINKS`.

<!-- step apply-policy -->
### 8. Store the reviewed permissions

```bash
daimon spaces apply "$CONVERTED" --tenant "$TENANT" --base "$BASE" --stage-only --why "Scheduled server replacement" --approved-by "$APPROVER"
```

<!-- step enable-spaces -->
### 9. Turn on Spaces

```bash
daimon features set spaces on --tenant "$TENANT"
```

<!-- step preview -->
### 10. Review the agent move

```bash
daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES" --dry-run
```

Repeat `--from` for each old server. The preview lists every agent, prompt and
rule, and exits 1 when something needs a person.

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
- The receiver cannot serve agents that Daimon holds itself. The preview shows
  them as blocked.

<!-- step apply-swap -->
### 11. Move the agents

```bash
daimon cutover swap-server --from "$SOURCE" --to "$RECEIVER" --names "$NAMES"
```

It saves the agents to a private file and prints the file's path. Copy the file
somewhere safe and set `COPY` to its path. Then it saves all rules, changes
each agent and checks for remaining planned edits. Continue on exit 0 with
`Done` or `Nothing is left to move. Nothing was written.`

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

Apply the reviewed configuration with both registrations to the deployment.
Start the new server and confirm that it is ready. Then start the services
needed for acceptance. Point incoming events at the new server where needed. Keep ordinary routines paused and the
outage in effect. Start only the workers needed for the acceptance checks.

When company data becomes available in an open Discord thread or private chat,
the next eligible message replaces that person's session once. Continue in
the same conversation. The first reply can take longer while the agent
carries over a summary and saved files when possible. It can fall back to
recent messages.

Budget one extra billed turn per person and open conversation when Daimon
summarizes a session that already answered. The next message in an open
private chat also replaces its session if it still has writable shared
memory. That change carries forward recent text.

Mention the agent when asking for company data in a room. If the agent asks
for another mention, send a fresh message that mentions it. Editing the
earlier message does not count.

<!-- knowledge: web -->
Web chats cannot read company data from the receiver. An open web chat
that still has writable shared memory gets a replacement session on the
next message. Daimon carries forward recent conversation text.
<!-- /knowledge -->

If Daimon restarts during an answer in a Discord thread that ever had the
receiver, it discards any reply it has yet to post. Retry the request in
the same thread.

<!-- step check -->
### 16. Check the working system

Use three test accounts with different access to the same test data. Check an
allowed read, a search, a refused read, an approved test write and one
controlled scheduled run under its intended owner. Confirm that incoming events
arrive. Once the checks pass, remove the old registration and resume ordinary
routines and workers. Confirm that workers make progress.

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

Once the receiver is registered, roll back only to a release that includes
the [signed receiver on the session connector route](https://github.com/pymc-labs/daimon/pull/2242).
An older release can recover an answer without the receiver's audience check.
Removing the declaration leaves existing sessions that list the receiver in
place.

Stop everything again and make sure both registrations are available. The
command below restores agents. Run it once for each file that step 11 saved.

Restore the database backup from step 6 to recover permissions, rules,
routines and links only before ordinary work resumes. Reconcile any completed
external writes, including controlled acceptance writes, before recovering.
Once ordinary work resumes, plan a targeted recovery that preserves it.

<!-- step undo -->
```bash
daimon cutover swap-server --restore "$COPY"
```

An agent that was edited after the move stays as it is, and the command names
it and exits 1.
