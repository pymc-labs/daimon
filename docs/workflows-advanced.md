# Advanced workflows

Post to chat, start runs from mentions and polls, save state between runs, write
without asking inside a scope, and follow runs on a board. Each is a field of the
workflow spec.

## Post to chat

A Post step sends a message and carries on. A Finish step posts the same way.
`to` is `home`, `owner`, `run_as`, `origin`, a channel or thread id, or a template.
`origin` is the thread a mention or a chat card started the run in.

```yaml
nodes:
  announce:
    kind: post
    to: "${{ inputs.channel }}"
    thread: "Weekly digest ${{ run.date }}"
    mention: ["person:slack:U123"]
    message: "${{ steps.draft.output.text }}"
```

A templated target must be one of the spec's `destinations`, a thread under a listed
channel, the run's `origin`, or a thread this run opened. A templated person in `to` or
`also` may also be someone an ask of the run sent a DM. Anything else is refused and
the step fails. A test run posts to the tester only. A post that fails before any of it
lands is sent again under the step's `retry`.

`thread` finds the thread with exactly that title under a channel, or creates it. A
post step can run inside a For each, once per item. Its output holds the `status`,
`channel`, `thread`, `message` and `link` of the post.

On Discord, a titled post also finds a thread by name. Slack and Teams threads
are found only from Daimon's own record. A person is `person:<account id>` or a chat user
id like `person:discord:<id>`; a rendered value can drop the `person:`. An id with no
linked account is left out and the run says so. An approval left unable to reach
enough people fails; `tolerate_failures` keeps a For each going. A `role:` mention is named but never
pinged, and a Teams post has no link. An ask in a thread tags the people it asks.

The files a step makes stay available to later posts and to the run page until its run
leaves the history. A post or finish attaches only files the run's own steps made, ten at
most; the rest are dropped and the run says so.

A post or ask is markdown in chat, and an ask's title is its heading. A post's files go on
its message on Discord and after it on Slack. On Teams they follow the message: saved to the channel's
Files tab where channel files are on, or offered to the person in a 1:1 chat to save to their OneDrive. A file that
is too big, or that Daimon cannot read or send, is named in the post, which still goes.

## Ask each item

An Approval inside a For each asks each item's people on its own. Its templates read
`item` and `index`. Each item waits for its own answers, days apart if need be, until
its timeout or the run's deadline. While its items only wait, the run reads waiting and
lists who answered and who is still asked.

```yaml
ask_releases:
  kind: for_each
  items: ${{ steps.list.output.releases }}
  concurrency: 50
  do:
    kind: approval
    approvers: ["${{ item.a }}", "${{ item.b }}"]
    min_approvals: 2
    show: "Sign off on ${{ item.name }}?"
    timeout: {after: 5d, route: reject}
```

Each item's output is its answer, as an Approval step's output, and the For each lists them
in item order. A reject or a timeout is an answer. A timeout `route: fail` fails the item.
An item has no steps to go to, so `routes`, `binds` and `otherwise` are refused. A choice
lists its answers in `options`. Approval items may run up to 200 at once, other items
10.

## Mentions

A mention trigger starts a run when someone tags Daimon in one of its `channels`, or in
a message that passes its `match` expression. The run is for that person, and its
inputs are untrusted. A direct message never starts one. `spend_cap_usd` sets the
trigger's own daily spend limit.

A redelivered message starts no second run. A message that starts nothing, such as a
held concurrency key, stays an ordinary chat message.

## Polls

A poll trigger calls another service's read tool every `every`, from 1 minute to 1 day.
Each new row starts a run, found by its `key`. The first check only records what is
there. With `rule: updated` and `watch`, a change to a watched field starts a run for
each change, or one ever with `once`. The first poll pins the tool. A tool that changed since then pauses the
trigger until you publish again, which clears the pin.

A Wait step can also `poll`: it calls a read tool every `every` until `until` holds, or
its `timeout` route runs. A poll wait's result is untrusted input. While `workflow_polls` is
Off, nothing polls and no poll run starts.

## Publishing

Publishing a changed step makes the workflow run as you. So does a trigger added, removed or
of another kind. Publishing only a schedule's times and `with` values, or the inputs'
defaults, keeps the earlier publisher and their approvals. An editor can so change the data a
workflow works on, but not what it does with the publisher's access.

Publishing approves, under your name, writes without asking, built-in tools, code with
network access, an unsigned webhook, a budget over the default, and outside input that
reaches a write. An approval carries over to your later versions while its step stays the same.

An agent key asks instead of publishing. The workflow's owner, the person it works for or
an admin decides in the inbox or on a card. Until then the live version keeps running. An
approved change runs as whoever approved it. Admins get these requests by private message
once an admin [picks](messages.md) them.

A run keeps its version until it ends, even after a newer one is published. It stops at its
next step once the workflow is paused, archived or deleted, or its publisher leaves.

## Schedules and durations

A schedule with `every_weeks` and an `anchor` date fires on its cron every
that many weeks. A schedule with `at` fires once, even late, then never again. A
schedule and a daily spend limit use the workflow's `timezone`.

A duration like `2bd` counts business days, Monday to Friday, in the workflow's
`timezone`. Use it in waits and approvals.

## Saved state

A live run's Finish step can save `state`. The keys merge into the workflow's state
and a null value deletes a key. Later runs read it as `${{ workflow.state.key }}`.

`${{ workflow.last_run }}` is the latest succeeded live run, with its `number`,
`started_at`, `ended_at`, `output` and `posted` links. `${{ run.date }}` is the day the
run started in the workflow's timezone. `last(list, n)` takes a list's final items.

A test run or a failed run saves nothing. State over 64 KiB fails the run and
changes nothing. State is untrusted input, so a step that reads it and writes needs an
approval.

```bash
daimon workflows state show <workflow> --tenant <id>
daimon workflows state clear <workflow> --tenant <id>
```

`state show` prints what the runs saved. `state clear` forgets it.

<!-- knowledge: web -->
In the web app, viewers see the State tab and editors clear it.
<!-- /knowledge -->

## Tools a step may use

An Agent step's `tools` lists the tools it may use, as `server/tool`, and its `writes` says
which of them may change things. Publishing approves each listed tool that `writes` allows,
so a call to it asks nobody, even at Ask first. It still does not
run at No access, on a paused connection, or once whoever published lost access. A test run
changes nothing.

`other_tools` says what a call to any other tool does, Daimon's own tools included. Set it on
a step, or for every step under `defaults`:

- `refuse`, the default, tells the agent no, and the step goes on.
- `stop` ends the step, which fails with the tool's name and is not tried again.
- `ask` sends whoever published the version a direct message with the exact call.

Allow once lets that call through one time. Always allow also adds the tool to the step and
publishes only that. If the step has changed since, it allows the tool for this run. With no
answer in a day the call is refused, and the step goes on.
Waiting does not use up the step's `timeout`. A test run refuses the call instead of asking.

## Writes inside a scope

`writes_to` on an Action or an agent step lists the writes it may make with nobody
watching. Each entry names a `tool`, a `where` rule for every argument that matters,
and `free` for arguments that may be anything. A `where` rule is `in`, `prefix`,
`domains` or `created_by`.

```yaml
writes_to:
  - tool: notes/update_page
    where:
      page_id: { created_by: { tool: notes/create_page, id: ".id" } }
    free: [text]
```

A write goes out only when every argument fits. `created_by` allows only ids this run
made. A write that fits goes out even when outside input steers the step. A scope
needs `workflow_scoped_writes`. Publishing approves the scope.

On an Agent step, `writes_to` also limits a tool that `writes` allows.

## Company data in a step

An Agent step can use a company data server, a [connection](connections.md), when it works
in a Discord channel or public thread, or with no place. List each tool in the step's
`tools`: publishing then gives your yes to use it. Its agent can run on Claude, OpenAI or
Gemini. Self-hosted agents can't use company data. A step on OpenAI needs its built-in
tools approved, which gives it a shell, so what it reads can reach whatever that shell can.

The agent must be allowed to use connections, and the
[room rules](outside-people.md#data-servers-in-rooms) must hold at each call. They hold for
whoever published the step, whoever started the run. In a test run they hold for the tester
and for whoever last edited the draft. A step with no place works as the publisher's own
private chat would. In a test run it reads only when the tester last edited the draft.

A step's output shows what it read. Everyone who can open the workflow can see it, and
publish warns when the workflow is shared.

The step changes company data only in a live run, with the tools that `writes` or `writes_to`
allows. That stands in for the server's card. In a room, only the team may be able to read
it. Actions that need a person, file edits and personal Google tools stay closed. A test
run only reads. Publish again to let a step use tools added to the server since.

Publish refuses a company data tool in an Action or a poll. It also refuses one
off Discord or on a self-hosted agent, and one that admins turned off.

In one try, a step cannot send the same change twice, unless the first one certainly
changed nothing. If the answer is lost or unclear, the step is told the change may have
been made.

If a step fails after a change that may have been made, Daimon does not retry it by itself.
Where it would have, the run stops at that step until a person decides, and a For each item
fails. The same holds when a spending limit stops the step. A loop that returns to the step
can send the change again.

## Trust outside input

A spec's `untrusted_waiver: <reason>` lets every step write after reading outside
input, with nobody approving each write. Each write still needs its own grant, and the
run records each write sent under the waiver. Publishing approves the waiver, and again
whenever its reason or a step it lets write changes. Without one, publishing approves each
such step on its own.

## Code step data

A code step's inputs and result hold up to 4 MiB each, set by
`DAIMON_WORKFLOWS__CODE_IO_MAX_BYTES`. A run's step results hold up to 64 MiB in all, set
by `DAIMON_WORKFLOWS__RUN_OUTPUT_MAX_BYTES`; a step past it fails.

## Read a chat window

An Action with `tool: daimon-mcp/read_window` reads Discord as the person the run acts as.
No chat sees this tool; [a routine's run](routines.md#read-a-whole-period) does. It returns
permitted messages in up to 20 `channels`, and their public threads unless `threads: false`,
from `since` up to but not including `until`, oldest first.

Private threads, sealed thread notices and forwarded text are left out. `exclude` leaves
out threads, or channels with their threads. An unreadable channel or public thread fails the
window. Over 5,000 messages or 4 MiB, or without the bot's message content access, it fails
and returns nothing. Its result is outside input.

A workflow with such an Action publishes only where `DAIMON_MCP__PUBLIC_URL` and
`DAIMON_MCP__JWT_SECRET` are set.

## Sealed workflows

A private workflow with `sealed: true` runs only as its owner, and only its owner publishes
it. A run's inputs, outputs and messages show only to the person it ran as, so a later owner
sees none of them. Others see each step's status, timings and error class. Only that person
can rerun or fork a sealed run.

A sealed workflow stays private, has no `label`, `card` or saved `state`, and no workflow can
call it. It may call an unsealed workflow, whose runs follow that workflow's own visibility.
Its `retention_days` keeps finished runs for fewer days than the deployment does, at least 1.
A [page lock](imports.md#lock-a-page) can pin one sealed version, whose runs' `artifact_db_write`
Actions then write the locked page. Such Actions get data back, `{revision, deleted}` from a
write and `{revision, documents}` from `artifact_db_query`, and it is outside input.

`daimon workflows show-run <run> --tenant <id> --outputs` prints each step's input and output
as JSON. An operator acting `--as` the person a sealed run ran as sees its data.

## Board and calendar

Give steps a `stage` and the spec a `card` of `fields`, with `date` naming one of them.
The Runs tab then shows a board with a column for each stage, then Done and Failed.
With a `date`, it shows a calendar of the runs by that date.

```bash
daimon workflows runs --tenant <id> --workflow <workflow> --view board
daimon workflows runs --tenant <id> --workflow <workflow> --view calendar --month 2026-11
```
