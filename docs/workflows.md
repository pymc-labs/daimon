# Workflows

How workflows run, how people take part in them from chat, and what an admin
turns on and limits.

A workflow is a graph of steps that runs on its own: agents, conditions, code,
tool calls, questions to people and waits. You edit a draft and publish it as a
numbered version. Every run keeps a tamper-evident record of its steps.

## Turn workflows on

Workflows are On by default, with their pages ([`workflows`](features.md#workflows)
and [`web.workflows`](features.md#web-app-workflows)), webhook triggers, code
steps, scoped writes, mention triggers and poll triggers; an admin can turn any
of them Off.

```bash
DAIMON_FEATURES__WORKFLOW_WEBHOOKS=off
```

While `workflows` is Off, every path refuses: the workflow pages, the workflow
tools, `/workflows` in chat, webhooks and the `daimon workflows` commands.
Runs already started stop at their next step without spending.

| Feature | Key | Default |
| --- | --- | --- |
| Workflows | `workflows` | On |
| Web pages | `web.workflows` | On |
| Webhook triggers | `workflow_webhooks` | On |
| Code steps | `workflow_code` | On |
| Mention triggers | `workflow_mentions` | On |
| Poll triggers and waits | `workflow_polls` | On |
| Scoped writes | `workflow_scoped_writes` | On |
| Run budget | `workflow_run_budget` | $5 |
| Run history | `workflow_retention_days` | 90 days |

The files a step makes stay available to later posts and to the run page until its run
leaves the history.

A post or finish attaches only files the run's own steps made, ten at most; the rest
are dropped and the run says so.

A post or ask is markdown in chat, and an ask's title is its heading. A post's files go on
its message on Discord and after it on Slack. On Teams they follow the message: saved to the
channel's Files tab where channel files are on, or offered to the person in a 1:1 chat to save
to their OneDrive. A file that is too big, or that Daimon cannot
read or send, is named in the post instead, and the post still goes.

Deployment caps on steps, runs, items and webhooks are under
[Workflows settings](configuration.md#workflows).

## Steps

| Kind | Does |
| --- | --- |
| Agent | An agent does the work and returns named fields |
| Branch | Picks the next step by a condition |
| Transform | Computes values from earlier results |
| Code | Runs a Python script |
| Action | Calls one of the default agent's tools with fixed arguments, signed in as the agent, not as a person |
| Approval | Asks people to approve, choose, or answer |
| Wait | Waits for a time, a date or an event |
| For each | Runs one step for each item of a list |
| Workflow | Runs another workflow and takes its output |
| Post | Posts a message and carries on |
| Finish | Ends the run and can post the result |

Values come from `${{ }}` expressions, such as `${{ steps.draft.output.text }}`.
Whole and decimal numbers mix in comparisons and arithmetic, and a failing expression
names the field and the value. A step reads only the inputs and the steps before it. A
loop needs a most-visits limit.

Validate, the draft view and publish run the same checks and name each problem, and a draft
with errors cannot be published. Errors include a disabled feature, a provider or model
the step can't use, approvers not on the team, called workflows that can't run, unknown
cloud computers, places Daimon can't post to, and Action tools the server does not offer.
A warning, such as a budget below a step's usual cost, does not block.

An Agent step can load skills from the workspace library by name. Each publish
pins the version it saw, so a later library edit reaches runs after a republish.

Renaming an agent renames it in every draft and published version, so its steps
keep working. A step whose named agent is gone fails; no new agent is made.

An Agent step can work in a place: home, where the run started, or a channel or
thread. The place's access rules apply, and the agent can post there itself. A
later step reads where it posted in `steps.<id>.posted`. With personal memory, the
step reads the memory of the person the run is for. Its result is private and it
works in no place, so only a Post to that person can use the result. It asks only
that person, by DM. Only that person or an admin can restart the run.

`writes: policy` lets a step write exactly as the server's rules for unattended
runs allow. An output field can hold `properties` and `items`, and `required` lists the
mandatory ones; without it every field is required. An agent or code step's
`output_required` does the same for its top-level fields. Publish refuses a read of an
optional field unless it sits under `has()`. A step with no output fields
completes with its plain reply as its summary. A step that can finish early ends the run quietly when its reply starts
or ends with `NO_POST`.

An Agent step runs on the model provider of the place it works in. Its `model`
must be one that provider offers. On OpenAI and Gemini a step can't pick its own
model: publish refuses any `model` other than its channel's. OpenAI always gives an agent a shell, so a step
there needs built-in tools on. A test run gives it the shell only once the published
step's built-in tools are approved and the draft step, its agent and its home are as
published, and else fails just that step.

## Triggers

A workflow starts by hand, on a schedule, from a webhook, from a chat mention,
when a tool's data changes, or when another workflow finishes. Another workflow
can also call it as a step, which takes its output and the files its Finish posts.
[Advanced workflows](workflows-advanced.md) covers
mentions, polls and schedules.

A schedule fires each slot once. A missed slot is skipped, unless the trigger
catches up with one run. While a workflow needs an owner, its schedules and mentions
are skipped. A schedule that takes on its workflow's time zone keeps its wall-clock
time, never fires a day twice or skips it, and the owner is told.

A webhook trigger checks the sender's signature: Standard Webhooks, GitHub,
Stripe, Slack or a bearer token. Each delivery starts at most one run. A repeat is
recognised for 30 days after its payload is deleted. The trigger
has a test URL that captures one delivery as a test run. Only signed deliveries count
toward a webhook's rate limit. A delivery over it is dropped and counted in the Deliveries
tab, and the owner is told once a day. A refused delivery keeps its reason there and in
the CLI. A signed delivery to a paused workflow answers 409.

## Asks in chat

An Approval step asks people by direct message or in a thread. On Discord, the person answers by reply; on Slack, in the thread under
the message; on Teams, with the card's button. In a thread, an answer from
someone who was not asked is refused.

<!-- knowledge: web -->
The web app's inbox shows the same asks.
<!-- /knowledge -->

An answer can be approve or reject, a choice, text, or a form. A form's number and
yes-or-no fields take typed text, and other text is refused. In a thread, a reply that
names no option goes to the step's `otherwise` route, with its text. Several approvers
count as distinct people, and the person who started the run cannot approve it
unless the step allows it. An unanswered ask times out to its own route. An approval
that nobody can answer fails at once.

An agent step can also ask a question. The step waits, and the answer resumes the
agent's session. The ask never expires on its own; it is held until the run's deadline.

## Build and run

<!-- knowledge: web -->
In the web app, you build a workflow on a canvas from a blank draft or a
starter. Ask Daimon, beside the canvas, edits the draft with you through the
workflow tools.
<!-- /knowledge -->

A private workflow is hidden from other members until you share it.

On Discord, Slack and Teams, ask the agent to build or change a workflow, and it
edits the draft with the same tools.
<!-- knowledge: web -->
It links the workflow's page in the web app for the full canvas.
<!-- /knowledge -->

`/workflows` opens the workflows panel on Discord, Slack and Teams. In chat, the
agent does not publish or start a live run itself. It posts a card for you to
press: the draft with Publish, or the inputs with Run. A run started from a card
shows on a run card that follows it.

A Finish step can post the result to the workflow's home channel, a thread, its
owner or the person it runs as. A Post step does the same mid-run, as
[Advanced workflows](workflows-advanced.md) shows. When runs fail, the owner gets one card for each
streak of failures.

## Grants and the Rule of Two

A step that sees outside input must not also write. Outside input is a webhook
body, a manual run's inputs, an answer from someone who cannot edit the workflow, or a
fetched web page.
Validation refuses such a step unless an Approval before it binds the write. A write inside a
[scope](workflows-advanced.md#writes-inside-a-scope) is the one exception.

A bound write sends exactly what was approved. An Agent step sets each write
tool to allow, ask or refuse, and refuses any tool it does not name. An ask
pauses the step until a person answers, in a DM, the step's thread or the inbox;
the agent then hears what was sent and carries on. An agent step set to propose
its writes sends only the ones a person approves, at most once: if sending was
cut off, the step hears it may have been sent.

The agent's own [tool rules](permissions.md#agent-tool-rules) apply too: a tool
they refuse is refused, and one they ask about is asked of the step's approvers.
Validation warns on a step that names a tool they refuse or ask about.
A test run asks only its tester, who answers every ask. A test run never writes
to real systems.

Some settings need an admin's approval before a version goes live: writes
without asking, built-in tools, code with network access, an unsigned webhook,
a budget over the default, or a step that trusts outside input. The admin approves from the inbox, and the grant
carries over to later versions.

## Runs

You can cancel a run, retry it from the step that failed, or rerun it from any
step with the earlier results reused. Runs past a workflow's active limit queue.
A run ends when it passes its deadline or spends its budget.
A step that spends its own `budget_usd`, or `defaults.budget_usd`, stops and fails with the reason.
A step's `timeout` is enforced.

A called workflow's cost counts toward its caller, and its budget is what the caller has left.
Calls running at once share the caller's budget: once it is spent, no new step of the caller or its calls starts.
An error Daimon cannot get past fails that run on its own, and other runs go on.
A run Daimon cannot read is left for a later check.
<!-- knowledge: web -->
The web app lists runs and inbox items a page at a time, newest first, and shows each
person only their own.
<!-- /knowledge -->

Each step's spend counts against the allowance of the person the run is for.

## Routines and workflows

An admin can move a routine to a workflow and back from the CLI.
The workflow takes over the routine's schedule, posts waiting to go out and
settings, and a paused routine moves paused. A routine that is
running, or already moved, stays. A copy made while migrating from another
system moves like any other and keeps its link to its source. A workflow on a
one-time or multi-week schedule cannot move back.

<!-- knowledge: web -->
The web app can move one too.
<!-- /knowledge -->

The routine's message becomes an Agent step with `writes: policy`. The step works
where the routine posted. If it did not post for itself, a Post step sends its
result there under the routine's agent. If it did, the Post sends only the files it made. A routine that posts to its owner's
direct messages becomes a private step with personal memory, then a Post to its
owner. The preview lists what the admin approves by moving it, which is nothing.

A Post step takes an agent in `as_agent`. With [agent identity](agent-identity.md)
on, the post goes out under that agent's name and picture. Otherwise it comes
from Daimon.

## CLI

The `daimon workflows` commands act as a workspace admin. Name the workspace with
`--tenant`, before or after the subcommand. A file argument of `-` reads stdin.

```bash
daimon workflows list --tenant <id>
daimon workflows show <workflow> --tenant <id>
daimon workflows export <workflow> --tenant <id> --out flows/
daimon workflows import flow.yaml --tenant <id> --owner <account> --set CHANNEL_ID=<id>
daimon workflows runs --tenant <id> --workflow <workflow>
daimon workflows cancel <run> --tenant <id>
daimon workflows redrive <run> --tenant <id>
daimon workflows verify <run> --tenant <id>
daimon workflows pause <workflow> --tenant <id>
daimon workflows resume <workflow> --tenant <id>
daimon workflows from-routine --tenant <id>
daimon workflows from-routine --tenant <id> --routine <routine> --apply
daimon workflows to-routine <workflow> --tenant <id>
daimon routines translate --dry-run --all-tenants
```

An import arrives as a draft owned by `--owner`, who must be a member. `verify`
checks a run's record. `from-routine` only previews until you add `--apply` and
name each routine.

### Edit, publish and run

```bash
daimon workflows update <workflow> flow.yaml --tenant <id> --set CHANNEL_ID=<id>
daimon workflows validate <workflow> --tenant <id> --file flow.yaml
daimon workflows publish <workflow> --tenant <id> --note "Ship it"
daimon workflows publish <workflow> --tenant <id> --request
daimon workflows approve-publish <request> --tenant <id>
daimon workflows deny-publish <request> --tenant <id> --comment "Why not"
daimon workflows start <workflow> --tenant <id> --input n=3 --test --follow
daimon workflows show-run <run> --tenant <id>
daimon workflows events <run> --tenant <id> --after 0
daimon workflows follow <run> --tenant <id>
daimon workflows fork <run> --tenant <id> --step <node>
```

`update` replaces the draft with the file and reports its problems. `--set NAME=value`
fills each `<NAME>` in the file and refuses a name the file does not use. `start`
types each `--input` by the workflow's input schema. `follow` prints each step change
and ledger event until the run ends, and exits with an error unless it succeeded.
`approve-publish` and `deny-publish` decide a publish request.

### Asks and webhooks

```bash
daimon workflows inbox --tenant <id> --as <account>
daimon workflows answer <item> --tenant <id> --as <account> --value n=3
daimon workflows answer <item> --tenant <id> --as <account> --reject --comment "No"
daimon workflows webhook show <workflow> <trigger> --tenant <id>
daimon workflows webhook rotate <workflow> <trigger> --tenant <id> --overlap 24h
daimon workflows webhook deliveries <workflow> <trigger> --tenant <id>
daimon workflows webhook replay <workflow> <trigger> <delivery> --tenant <id>
```

`--as <account>` acts as that member instead of as an admin. Only the member an ask
is for can answer it. `inbox` lists the open asks and, for an admin, the publish
requests. `webhook rotate` prints the new secret once.

## Limits

- A run form in chat holds 5 fields on Discord and 10 on Slack and Teams.
<!-- knowledge: web -->
- A longer form opens in the web app.
<!-- /knowledge -->
- A draft card does not refresh: an older card's Test run and Publish are refused.
- Publishing from chat records no note.
- On Teams, a run confirmation card cannot start a run. Teams also replaces the
  pressed card with the run card, the run form or the result.
