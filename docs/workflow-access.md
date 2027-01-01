# Workflow access and approvals

What publishing a workflow approves, whose access its runs use, and what its steps may
change with nobody asked. [Workflows](workflows.md) covers the rest.

## Publishing

Publishing a changed step makes the workflow run as you. So does a trigger added, removed or
of another kind. Publishing only a schedule's times and `with` values, or the inputs'
defaults, keeps the earlier publisher and their approvals. An editor can so change the data a
workflow works on, but not what it does with the publisher's access.

Anyone who can run a workflow uses its publisher's access. Admins can run any workflow, and
publish warns when the owner or people it is shared with can too.

Publishing approves, under your name, writes without asking, built-in tools, code with
network access, an unsigned webhook, a budget over the default, and outside input that
reaches a write. An approval carries over to your later versions while its step stays the same.

An agent key asks instead of publishing. The workflow's owner, the person it works for or
an admin decides in the inbox or on a card. Until then the live version keeps running. An
approved change runs as whoever approved it. Admins get these requests by private message
once an admin [picks](messages.md) them.

A run keeps its version until it ends, even after a newer one is published. Pausing the
workflow stops new runs. It cuts a running step off from company data, and an Agent step off
from Daimon's tools too. A run in progress otherwise goes on until you use **Cancel run**. It
stops at its next Agent or Action step once its publisher leaves the team. A workflow with
runs in progress can't be deleted.

## Tools a step may use

An Agent step's `tools` lists the tools it may use, as `server/tool`, and its `writes` says
which of them may change things. Publishing approves each listed tool that `writes` allows,
so a call to it asks nobody, even at Ask first. A step without `tools` has each tool approved
that `writes` allows by name. An approved tool still does not run at No access, on a paused
connection, or once whoever published lost access. A test run changes nothing.

`other_tools` says what a call to any other tool does, Daimon's own tools included. Set it on
a step, or for every step under `defaults`:

- `refuse`, the default, tells the agent no, and the step goes on.
- `stop` ends the step, which fails with the tool's name and is not tried again.
- `ask` sends whoever published the version a direct message with the exact call.

Allow once lets that call through one time. Always allow also adds the tool to the step and
publishes only that. If the step has changed or somebody else has published since, it allows
the tool for this run only. With no answer in a day the call is refused, and the step goes on.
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

An Action can read company data too, with no agent run and no model cost. It calls one tool,
and `steps.<id>.output.result` holds the server's answer. Set `defaults.agent`: the Action
follows that agent's rules. It works where its run started, or with no place. It only reads,
so a change needs an Agent step.

The agent must be allowed to use connections, and the
[room rules](outside-people.md#data-servers-in-rooms) must hold at each call. They hold for
whoever published the step, whoever started the run. In a test run they hold for the tester
and for whoever last edited the draft. A step with no place works as the publisher's own
private chat would. In a test run it reads only when the tester last edited the draft.

A step's output shows what it read. Everyone who can open the workflow can see it, and
publish warns when the workflow is shared.

An Agent step changes company data only in a live run, with the tools that `writes` or
`writes_to` allows. That stands in for the server's card. In a room, only the team may be able to read
it. Actions that need a person, file edits and personal Google tools stay closed. A test
run only reads. Publish again to let a step use tools added to the server since.

Publish refuses a company data tool in a poll, and one that changes data in an Action. It
also refuses one off Discord or on a self-hosted agent, and one that admins turned off.

In one try, a step cannot send the same change twice, unless the first one certainly
changed nothing. If the answer is lost or unclear, the step is told the change may have
been made.

If a step fails after a change that may have been made, Daimon does not retry it by itself.
Where it would have, the run stops at that step until a person decides, and a For each item
fails. The same holds when a spending limit stops the step. A loop that returns to the step
can send the change again.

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

## Trust outside input

A spec's `untrusted_waiver: <reason>` lets every step write after reading outside
input, with nobody approving each write. Each write still needs its own grant, and the
run records each write sent under the waiver. Publishing approves the waiver, and again
whenever its reason or a step it lets write changes. Without one, publishing approves each
such step on its own.
