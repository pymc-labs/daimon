---
name: workflow-authoring
description: Read, change and test a workflow's draft with the workflow tools. Use when someone asks you to build, change, fix or explain a workflow, or has one open.
---

# Workflow authoring

A workflow is a graph of steps that runs on its own. You change its draft; nothing goes
live until someone publishes it.

## Edit a draft

1. Read it with `get_workflow`. Note `revision`.
2. Change it with `edit_workflow_draft`, passing that revision as `base_revision`.
   Edits apply in order: `add_node`, `update_node`, `remove_node`, `connect`,
   `set_trigger`, `set_inputs`, `set_start`.
3. If the draft moved on, you are told its new revision. Read it again and redo the edit.
4. Fix the problems that come back. `validate_workflow` lists errors, warnings and grants.
5. Try it with `run_workflow` and `test: true`. A test run uses the draft and cannot write
   to real systems.

Publish only when the person asks. An agent key's publish waits for a person to approve it.

In Discord, Slack and Teams, link the workflow page for the full canvas and do not paste
the spec.

## Steps

| Kind | Use it to |
| --- | --- |
| `agent` | Have an agent do work and return `output` fields |
| `branch` | Pick the next step by a condition |
| `transform` | Compute values from earlier results |
| `code` | Run a Python script |
| `action` | Call one tool with fixed arguments |
| `approval` | Ask a person to approve, choose, or answer |
| `wait` | Wait for a time, a date or an event |
| `for_each` | Run one step for each item of a list |
| `workflow` | Run another workflow and take its output |
| `post` | Post a message and carry on |
| `finish` | End the run, with an `output` and an optional `deliver` or `state` |

Every path ends at a `finish`. A loop needs `max_visits`.

An agent step may work `at` `home`, `origin` or a channel or thread id. With
`memory: personal` it reads the run-as person's memory, works nowhere, and only a post
`to: run_as` may use its result. `steps.<id>.posted` lists where it posted itself.

An `action` calls its tool as `defaults.agent`, else the workspace's default agent, and that
agent must have the tool. An `action` reads company data only with `defaults.agent` set, and
never changes it.

An agent step lists `skills` by name from the workspace library; an unknown name is an
error. An `approval` with `otherwise` sends a reply that names no option to that step.

A `for_each` can `do` an `approval` to ask each item's people (`approvers:
["${{ item.a }}"]`); each item's output is its answer, a reject or timeout included. It
takes no `routes`, `binds` or `otherwise`; a choice lists `options: [yes, no]`.
Approval items allow `concurrency` up to 200, others 10.

## Expressions

Values use `${{ }}` expressions: `${{ inputs.topic }}`, `${{ steps.draft.output.text }}`.
A step reads only inputs and steps before it. A step that may have been skipped needs a
`has()` guard, as below. A branch condition is one whole expression. Agent
`instructions` take no expressions: pass data in `inputs`.

```yaml
output: ${{ has(steps.t) ? steps.t.output : {} }}
```

## Asks, writes and grants

An `approval` step asks people in chat or in the inbox. With `binds`, the write after
it sends exactly what was approved.

Outside input is untrusted: a webhook body, a stranger's answer, a page from the web. A
step that sees it and writes gets a warning, and publishing approves it, unless an approval
binds the write. With `writes: propose`, an agent proposes its writes and a person approves
each one. A spec-level `untrusted_waiver: <reason>` covers every step; writes keep their grants.

`writes` can instead map each write tool to `allow`, `ask` or `refuse`, with `*` for the
rest. Publishing approves each tool in the step's `tools` that `writes` allows. `other_tools`
(on a step or in `defaults`) says what a call to any other tool does: `refuse`, `stop` the
step, or `ask` whoever published it. An `ask` waits mid-step for `review` (people, the owner
by default) where `ask_in` says: `dm`, `thread` or `inbox`. Daimon's own writes cannot
ask, and a step with personal memory asks only the person it runs as, by DM.

Every live run acts as whoever published the workflow's steps, whoever starts it. Publishing
approves what the version needs, under the publisher's name: writes without asking, built-in
tools, code with network access, an unsigned webhook, a budget over the default, or a step
or workflow that trusts outside input. Publishing only new schedule times, `with` values or
input defaults keeps the earlier publisher and their approvals.

## Posts, triggers and time

A `post` step and `finish.deliver` take `to`, `thread`, `also`, `mention` and `message`.
`react` replaces `message` with an emoji or template on the message that started the run:
`to: origin` alone, Discord only, with a `mention` or `message` trigger.
`to` is `home`, `owner`, `run_as`, `origin`, an id or a template. A templated `to` must
be one of the spec's `destinations`, a thread under a listed channel, the run's `origin` or a
thread this run opened, and `destinations` hold fixed ids. A templated person in `to` or `also`
may also be someone this run's asks DMed. `thread` finds or
creates the thread with that exact title. People in `review`, `also` and `mention` are
`person:<account id>` or `person:discord|slack|teams:<user id>`; unlinked ids are left out,
and an approval left with too few people fails (`tolerate_failures` keeps a For each going).

Triggers also include `mention` (`channels` or `match`), `message` and `poll` (`agent`, a read
`tool`, `every`, `key`, and `items`). A `message` trigger is Discord only, fires on each new
message a person writes and takes `channels`, `match` or both. Its `message` has `text`, `author`,
`files`, `link` and `mentions`, each with `id` and `away` (`away`, `limited` or null). A workflow
that runs no agent, code or other workflow costs nothing. A wait can `poll` too. A schedule
takes a cron with `every_weeks` and an `anchor`, or one `at` time. A duration like `2bd` counts
business days in waits and approvals only.

## State, scopes and boards

`finish.state` saves keys for later runs. Read them as `workflow.state` and the last
success as `workflow.last_run`; `run.date` is the day the run started. Saved state is
untrusted input.

A step that must write with nobody watching lists `writes_to`: a `tool`, a `where`
rule per argument (`in`, `prefix`, `domains` or `created_by`) and `free` arguments.
`writes: policy` writes only as the server allows every
unattended run.

`stage` on a step and a `card` on the spec put runs on a board. `card.date` names the
field a calendar uses.
