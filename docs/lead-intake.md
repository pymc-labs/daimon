# Lead intake

Daimon can durably register consulting and project enquiries from Gmail or an
explicit Discord “register this lead” request. Enable the optional `lead-intake`
skill for classification and dossier preparation. There is no public web form,
historical import or email sending. The reply remains a labelled **DRAFT** inside
the lead's Discord thread.

## Operator setup

Apply database migrations and configure `DAIMON_CRYPTO__KEYS`. Lead evidence and
integration credentials use the deployment's MultiFernet key ring. Keep retired
keys available until their encrypted data has expired or been rotated.

Create two operator-owned, mode-0600 JSON files. Run:

```bash
daimon leads configure TENANT_UUID intake-config.json intake-credentials.json
```

Configuration contains the executing `agent_id` (the tenant-derived agent UUID),
`guild_id`, restricted sales `channel_id`, `source_connection_id`, actual
`gmail_mailbox`, `crm_connection_id`, HubSpot `portal_id`, recipient allowlist,
optional `routine_id`, notifier and resolver **user** IDs, pipeline, stage and
optional `deal_fields` mappings and `attribution_property`. Set `deal_fields` to
the HubSpot property/value pairs required by your deployment, such as deal type
and source channel.

Set `attribution_property` to the HubSpot deal property that
records how the enquirer heard about your organization. With this configured,
attribution submissions need `attribution_value` and a verbatim
`attribution_evidence` quote supporting it. Attribution without a verbatim
supporting quote is dropped. Daimon checks the property's visible
HubSpot options before recording a deal creation intent; a missing property,
hidden option or invalid value requires review. An empty `attribution_property`
disables attribution; supplied attribution is ignored.

`reconciliation_start` is a timezone-aware cutover
checkpoint; choose the current time to start without historical import. Names,
addresses, portal IDs and CRM field mappings are deployment-specific.
`gmail_mailbox` is required: unclassified discoveries and scan coverage are kept
per mailbox, so renaming the connection keeps them, with their expiry unchanged.

An example configuration using synthetic identifiers:

```json
{
  "agent_id": "00000000-0000-0000-0000-000000000001",
  "guild_id": "100", "channel_id": "200",
  "source_connection_id": "sales-gmail",
  "gmail_mailbox": "mailbox@example.test",
  "crm_connection_id": "sales-hubspot", "portal_id": "300",
  "recipients": ["enquiries@example.test"],
  "notifier_user_ids": ["400"], "resolver_user_ids": ["400"],
  "reconciliation_start": "2026-10-19T00:00:00Z",
  "mode": "capture", "revision": 1
}
```

The credential file contains `hubspot_access_token` and either a temporary
`gmail_access_token`, or `gmail_refresh_token`, `gmail_client_id` and
`gmail_client_secret`. Never paste these into chat or mount them in the agent's
vault. The existing host Discord bot credential supplies Discord I/O.
The configure command stores files locally without contacting providers; portal
and unique-property validation happen before CRM processing.

Gmail needs profile/message/list access and modify authority for archive, with
no outbound email scope. HubSpot needs company/contact/deal data access and
associations. Pre-provision the unique string properties
`daimon_company_identity` (companies) and `daimon_intake_identity` (deals) with
separate schema-write authority. Runtime fails closed if uniqueness or portal
identity cannot be verified. Configure the pipeline/stage and optional fields
for your portal; intake does not overwrite existing business fields.

A separate policy needs no new revision. It keeps chosen senders' mail in the
inbox, says whether another tool makes the deal for each post, and names who is
told:

```bash
daimon leads policy TENANT_UUID --inbox-sender github.com --deals-from-posts --owner USER_ID
daimon leads policy TENANT_UUID --route course=CHANNEL_ID:USER_ID
```

A route sends one kind of enquiry, such as a course enquiry, to another private
channel: the agent submits it as `routed` with the route's name. Its thread
tags the route's users, its email is archived, and it gets no CRM records.

## Modes and cutover

The default mode is `capture`: verified submissions are stored, with no Discord,
CRM or archive writes. After checking configuration and stopping any previous
writer for the mailbox, re-run configure with `mode: active`. Keep the revision
for a mode-only change. Increase `revision` for changes to connections,
destinations or other configuration; records accepted under an earlier revision
stop for operator review rather than being redirected silently.

`crm_paused` continues posting dossiers and archiving email, while stopping CRM
processing. Use `capture` to stop every external effect. Changing the mode does
not delete accepted work. Do not run two independent intake systems against the
same mailbox and CRM.

After reviewing changed connection configuration, a deployment operator can
explicitly rebind unfinished work with
`daimon leads adopt-config TENANT_UUID INTAKE_UUID REVISION`. This records the
old/new configuration in encrypted audit, performs no provider writes, and
requires a separate authorized resume. Completed work cannot be rebound. A
revision with a different guild or sales channel is refused: such records keep
their original readers and expire there.

Connection/destination changes are refused while unfinished records have effect
intents. Finish or reconcile that work with its original configuration first.
Configuration adoption applies only to work whose effects have not started.

## Run lead intake as a workflow

A lead intake routine can become a workflow that decides each mail in a step of
its own. Every hour it reads the mailbox, decides each new mail, looks up each
new lead's company and delivers what was decided. A step that decides a mail
never goes online, and a step that looks up a company never sees the mail.

1. Turn the routine off and let its last run finish, so no mail waits half done.
2. Move the routine onto a workflow. Its intake binding follows it.

   ```bash
   daimon workflows from-routine --tenant TENANT_UUID --routine ROUTINE_UUID --apply
   ```

3. Copy `defaults/workflows/lead_intake.yaml` and fill in `<AGENT>`, the
   routine's agent, and `<DECIDE>`, what decides each mail: its recipients,
   routes and what a lead's dossier holds. Keep each `<DECIDE>` line indented
   like the line above it. Then replace the draft with the copy.

   ```bash
   daimon workflows update WORKFLOW_UUID lead_intake.yaml --tenant TENANT_UUID
   ```

4. The owner publishes it. The publish names three Daimon actions and two
   waivers: one for the step that reads each mail, one for the step that reads
   pages online. An owner who is an admin approves them by publishing; otherwise the
   owner requests approval and an admin approves it.

   ```bash
   daimon workflows publish WORKFLOW_UUID --tenant TENANT_UUID --request --as OWNER_UUID
   ```

5. Try a test run, then resume the workflow.

   ```bash
   daimon workflows start WORKFLOW_UUID --tenant TENANT_UUID --test
   daimon workflows resume WORKFLOW_UUID --tenant TENANT_UUID
   ```

To go back:

1. Pause the workflow, and cancel any run still under way.

   ```bash
   daimon workflows pause WORKFLOW_UUID --tenant TENANT_UUID
   daimon workflows cancel RUN_UUID --tenant TENANT_UUID
   ```

2. Put back the version the move made, and have its owner publish it. Only the
   routine's own shape, published by its owner, can become the routine again.

   ```bash
   daimon workflows export WORKFLOW_UUID --tenant TENANT_UUID --version 1 --out routine.yaml
   daimon workflows update WORKFLOW_UUID routine.yaml --tenant TENANT_UUID
   daimon workflows publish WORKFLOW_UUID --tenant TENANT_UUID --as OWNER_UUID
   ```

3. Give the routine back its schedule and intake binding, then turn it on. Its
   resume delivers anything the workflow decided.

   ```bash
   daimon workflows to-routine WORKFLOW_UUID --tenant TENANT_UUID
   ```

## Qualification and delivery

Run `lead_intake_resume` to discover messages, then `lead_intake_read_source`
with each immutable message ID to obtain attachment-free original text. This
read-only path uses configured service credentials without exposing them; it
accepts only unexpired discoveries. Classify the returned source and submit the
same source ID with literal evidence through `lead_intake_submit`.

The model classifies each discovered message from its original source. The
skill rejects cold sales pitches, SEO offers, newsletters, recruiting mail,
invoices, automatic replies, bounces, phishing, calendar invites, partnership
spam, and course enquiries no route takes, as `other`. Such a message needs only its message ID
and a short reason. Core records `other` before any delivery, CRM or archive
effect, and verifies source identity, mailbox and literal enquirer and company
evidence. Ambiguous identity waits for review before CRM processing, while the
dossier can still be delivered.

A third outcome, `needs_person`, marks a message a person must see. Core forces
it for the mail provider's account notices, such as a security alert, and for a
lead sent to no configured recipient, too long to record whole, or whose sender
or company the email does not hold. Such a message is never posted or archived;
health counts it as held. An unknown draft field is ignored and named.

Each accepted lead gets a post in the restricted sales channel, named from the
email (company, else sender, else subject, up to 100 characters). Its thread
holds the dossier, research, translation and draft reply. Only configured user
IDs may be pinged; attachments are discarded. A lead's email is marked read and
archived after the dossier posts. Email that is not a lead is marked read and
archived when it is recorded, unless the policy keeps its sender.

Company domains, contact email and exact project descriptions are matched
conservatively; plausible conflicting records need a human selection. A deal
whose Discord link names the lead's own post becomes its deal. With deals from
posts on, intake waits up to an hour for that deal and never makes one. A
timed-out write stays uncertain until recovery finds the remote result.

Recovery replays only operations with native duplicate prevention: CRM
unique-key creates, one thread per starter, label-set archive and association PUTs. Uncertain Discord message POSTs require history
recovery or authorized starter resolution; they are never blindly reposted.

Dossier thread rules apply independently of the sales channel. Revoking thread
write permission stops further chunks and resume effects. Effects run only while
the configured sales channel is still the one the record was captured for.

## Tools and review

- `lead_intake_submit` verifies and records the immutable source. Replaying the
  same source returns the original intake and never replaces its accepted text.
- `lead_intake_resume` recovers pending effects. Without an ID it processes up to
  25 pending records, retries archives, and reconciles Gmail, including archived mail. Failed pages
  preserve discoveries without advancing the checkpoint. Repeated cursors fail
  closed. Resume/classify until both coverage and discovered work are clear.
- `lead_intake_resolve` records an authorized human's evidence and exact CRM
  selections, then resumes. Completed identities cannot be changed. An uncertain
  create must first be recovered; it cannot be replaced by selecting another ID.
- `lead_intake_decide` decides one mail in a lead intake workflow and ends that
  mail's step. The step reads only its own mail. It has no other tools, no web,
  no memory and no skill but `lead-intake`. An admin approves once that it
  reads outside mail.
- `lead_intake_research_subject` and `lead_intake_set_research` serve a workflow
  step that looks up a lead's company before delivery. It gets only the domain of
  the sender's company, looks it up online, and stores up to five lines. The
  dossier carries them under their own heading.
- `lead_intake_get`, `lead_intake_list` and `lead_intake_health` provide private
  readback. List supports `after_id` pagination and omits leads the caller may
  not read; health counts all records.
- Every submit that stores nothing is recorded with a reason code. Health shows
  the failed submits of the last day, the last reason and the oldest undecided
  message. It also shows held mail, the last good mailbox scan and any mailbox
  error.

Automatic resume batches take up to 25 readable records of the current
destination and revision. Others stay available to explicit single-ID resume.

## When lead intake needs a person

Lead intake tells its owners by DM. Add each with `--owner`, as
[Operator setup](#operator-setup) shows; `--clear` resets the whole policy.
With no owner named, it tells the owner of the bound routine or workflow.

A notice names no email text. A mail or lead notice comes once to each owner;
an owner added later also gets those still held or in review. Late-mail and
failed-runs notices repeat only after the problem clears and returns.

| Notice | What to do |
| --- | --- |
| A mail in the shared inbox needs a person. | Open the mail in Gmail and act on it. Lead intake leaves it unread in the inbox. |
| A lead waits for a person's review. | Open the lead's thread from the notice and ask Daimon there to review it. With no thread, run `/leads` in its channel first. |
| An enquiry for another team waits for a person's review. | Do as for a lead. If Daimon may not post in that team's channel, allow that first. |
| Some mails have waited over 3 hours without a decision. | Check that the lead intake routine or workflow runs. The mail stays in the inbox. |
| The last two lead intake runs failed. | Find the cause in the routine's runs, or in [lead intake's health](#tools-and-review), and fix it. The mail waits. |

A mail or lead notice goes only to owners who can read its sales or team
channel. Owners a DM cannot reach are skipped. Notices wait while
[Direct messages](direct-messages.md) is off for the workspace.

A lead intake workflow sends its own failure card instead, once per failing
streak. A run fails when it leaves mail undecided or research undone. The card
goes by DM to the `--owner` owners, else to the home channel or owner. A
redriven run passes once later runs did that work, unless a lead went out
unresearched:

```bash
daimon workflows runs --tenant TENANT_UUID --workflow WORKFLOW_UUID
daimon workflows redrive RUN_UUID --tenant TENANT_UUID
```

To stop intake, turn the routine off or pause the workflow. A run under way goes on;
cancel a workflow's run as [going back](#run-lead-intake-as-a-workflow) shows.
Later runs pick up undecided mail until its record expires
([Retention and deletion](#retention-and-deletion)).
[`capture` mode](#modes-and-cutover) stops only intake's effects.

## Who can read a lead

A lead's readers are fixed when it is captured: the people who can read its
sales channel's history, and its thread. [Who can read a lead](lead-intake-readers.md)
explains the rule.

## Retention and deletion

Lead text, names, research, draft and resolution evidence are encrypted for at
most 90 days. Reconstructed raw email excludes attachments and expires after
seven days; operators can shorten both periods. The scheduler erases expired
content independently of mailbox activity; reads hide expired evidence immediately and resume also enforces erasure.
After expiry, only a tenant-scoped source digest and minimal ledger metadata
remain. This tombstone prevents the same email being processed again. Effects,
remote IDs and resolution audit are erased with the content.

Tenant deletion cascades through intake storage. Account privacy deletion erases
that actor's submitted lead evidence and associated local audit/effects while
keeping a replay tombstone. External enquirers can request deletion through the
workspace operator; intake is tenant business data, not personal memory.

Local erasure deletes no HubSpot or Discord copy and no historical backup.
Operators apply their backup expiry policy, and delete provider copies by the
recorded remote identities before erasing local content. A local purge is no
proof that provider copies are gone. Lead content never enters memory, cards or
public artifacts.
