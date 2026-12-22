# Switch day

Move one workspace from an old tool server to a signed receiver during an
announced outage.

Rehearse the whole procedure on staging first, with the same release, tool
list, names and permissions files that you will use on the day.

This procedure starts with Spaces off. Resolve existing Space settings before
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

Before the day:

- Review every saved routine and watch that uses the old server. Settle the
  ones that depend on a personal account or have no owner.
- Settle references to an old tool that became several new ones. Every saved
  instruction must still name the action it means.
- Run the preview in step 10 and settle every line that is blocked, clashes or
  needs review. A saved rule or a switched-off tool with no new name stops the
  move.
- Remove the old server from the deployment's default agent files. A default
  that still names it attaches it again at the next start.
- Review the [receiver registration requirements](mcp-servers.md#prepare-and-check-a-signed-receiver)
  and finish its information-protection checks.

Stop on any failed command, incomplete list or unexpected change, and keep the
outage in effect until you know the cause.

The new server has its own operator guide. Where a step mentions the new
server, run that guide's commands.

## Procedure

<!-- step announce -->
### 1. Announce downtime

Say when the outage starts and that running requests and jobs may be
interrupted. If a write was interrupted, find out what happened before anyone
sends it again.

<!-- step stop -->
### 2. Stop the deployment

Stop all bots, APIs, relay processes, schedulers and background jobs, and the
new server and its sync jobs. Keep the database running.

The move in step 11 refuses to run while the database shows a bot or scheduler
process, a running conversation or a long job. It cannot see an API, a relay or
the new server, so check those yourself. After a hard stop, wait a few
minutes for conversations and jobs to expire.

<!-- step backup -->
### 3. Take the final backup

Follow the [backup procedure](operations.md#create-a-backup). Verify that it
completed and record its location.

<!-- step exports -->
### 4. Take the final exports

Confirm that the approved exports are complete. Keep the account-link export at
the path named by `LINKS`.

<!-- step registration -->
### 5. Install and check the new registration

Install the reviewed deployment configuration with the new registration and
without the old one. Keep everything stopped.

```bash
daimon mcp identity-check-tools "$RECEIVER" "$TOOLS"
```

Require an exact match.

<!-- step convert -->
### 6. Convert the permissions file

```bash
daimon spaces convert "$POLICY" --server "$RECEIVER" --output "$CONVERTED"
```

Review the converted file, its servers and every setting carried over.

<!-- step check-policy -->
### 7. Check who can reach each Space

```bash
daimon spaces check "$CONVERTED" --tenant "$TENANT" --full
```

Review every gain and loss of access. Set `BASE` to the value it prints.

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
  gets one. The preview stops if another old server may provide that tool. Name
  it on or off there first. A tool added to the receiver's list later starts on, so review each
  addition.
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
each agent and checks again. Continue only when it ends with `Done`.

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

Set `RUN` to the run it prints and list the skipped places. A routine that the
outage interrupted is skipped until one of its runs finishes. Step 17 returns
to them.

<!-- step import-links -->
### 14. Import account links

```bash
daimon cutover links import --tenant "$TENANT" --export "$LINKS"
```

Review conflicts and links that wait for an account. Do not replace an existing
link to make the totals match.

<!-- step install -->
### 15. Finish installing the new server

Confirm that the new server is ready to start and the old registration is gone.

<!-- step start -->
### 16. Start

Start the new server first, then the deployment, then its routines and
workers. Point incoming events at the new server where needed.

<!-- step finish-reword -->
### 17. Finish the skipped routines

When each skipped routine has finished a run, reword it:

```bash
daimon cutover reword install --tenant "$TENANT" --run "$RUN"
```

Repeat until it skips nothing. Skip this step when step 13 skipped nothing.

<!-- step check -->
### 18. Check the working system

Use three test accounts with different access to the same test data. Check an
allowed read, a search, a refused read, an approved test write and one
scheduled run. Confirm that workers make progress, incoming events arrive and
routines run under their intended owners.

<!-- step retire -->
### 19. Retire the old server

Retire it later, after acceptance and with a separate authorization.

## Undo the move

Stop everything again and put the old registration back. The command below
restores only the agents. Permissions, rules, routines and links are in the
database, so restore the backup from step 3 to take those back too. Run it once
for each file that step 11 saved:

<!-- step undo -->
```bash
daimon cutover swap-server --restore "$COPY"
```

An agent that was edited after the move stays as it is, and the command names
it and exits 1.
