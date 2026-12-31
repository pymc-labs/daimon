# Lead intake

Lead intake records project enquiries from Gmail or explicit Discord requests. The `lead-intake` skill helps classify them and prepare dossiers. Drafts stay in private lead threads.

## Operator setup

Apply migrations and set `DAIMON_CRYPTO__KEYS` to encrypt lead evidence and credentials. Keep retired keys until data expires or is rotated.

Create two operator-owned JSON files (mode 0600), then configure the tenant:

```bash
daimon leads configure TENANT_UUID intake-config.json intake-credentials.json
```

Match the intake agent, Discord server and channel, Gmail connection and mailbox, CRM connection and portal, recipient allowlist, pipeline and stage to configured accounts. Optional settings cover the routine, notice owners, resolvers, field mappings and attribution. Set `gmail_mailbox` to track discoveries and scan coverage.

Configure the CRM attribution property and accepted values first. Give a value and verbatim source quote. Before creating a deal, Daimon checks options and holds missing properties, hidden options or invalid values for review. With no property configured, it ignores attribution.

Set `reconciliation_start` to a timestamp with timezone; use the current time to skip historical import. Use `mode: "capture"` for the first configuration review. A mode-only change keeps the revision; changes to connections, destinations or other configuration need a higher `revision`.

Keep credentials out of chat and the agent vault. The command stores them locally. Portal and CRM property checks precede processing.

Gmail needs profile, message, list and modify access. Intake never sends mail. Give the CRM company, contact and deal access. Create unique identity properties. Writes require verified uniqueness and portal.

Policy can keep sender mail unread, mark deals from posts, or route enquiries to another private channel:

```bash
daimon leads policy TENANT_UUID --inbox-sender example.org --deals-from-posts --owner USER_ID
daimon leads policy TENANT_UUID --route course=CHANNEL_ID:USER_ID
```

A routed enquiry is recorded with its route name and posted in that channel. Its email is archived; no CRM record is created. The owner and destination must access the private thread.

Use `--inbox-sender` to keep that sender's mail unread without notices.

## Modes and cutover

Use `capture` to review the setup before setting `active`. Capture stores decisions and skips posts, CRM writes, archiving and unread-part holds. Use one intake system per mailbox.

`crm_paused` posts dossiers and archives email while pausing CRM actions. All modes allow private hold notices. A mode change retains accepted work.

If connections or destinations change while a record has no effects in progress, an operator can explicitly rebind unfinished work:

```bash
daimon leads adopt-config TENANT_UUID INTAKE_UUID REVISION
```

Adoption records the old and new configuration in encrypted audit, makes no provider writes, and requires a separate authorized resume. Completed work cannot be rebound. A change to the Discord server or destination channel is refused because existing records keep their original readers. Connection changes are refused while unfinished records have effect intents; finish or reconcile that work with its original configuration first.

## Run intake as a workflow

Pause the routine and let its last run finish. The workflow decides each message in its own step.

1. Convert the routine:

   ```bash
   daimon workflows from-routine --tenant TENANT_UUID \
     --routine ROUTINE_UUID --apply
   ```

2. Copy `defaults/workflows/lead_intake.yaml`. Set `<AGENT>` to the routine's agent and replace `<DECIDE>` with the recipients, routes and dossier requirements. Keep the template indentation, then update the workflow:

   ```bash
   daimon workflows update WORKFLOW_UUID lead_intake.yaml --tenant TENANT_UUID
   ```

3. The owner publishes and approves three actions and two waivers for mail reading and web research. Every run acts as the owner.

   ```bash
   daimon workflows publish WORKFLOW_UUID --tenant TENANT_UUID --as OWNER_UUID
   ```

4. Run a test, then resume the workflow:

   ```bash
   daimon workflows start WORKFLOW_UUID --tenant TENANT_UUID --test
   daimon workflows resume WORKFLOW_UUID --tenant TENANT_UUID
   ```

To move back, pause the workflow and cancel any active run:

```bash
daimon workflows pause WORKFLOW_UUID --tenant TENANT_UUID
daimon workflows cancel RUN_UUID --tenant TENANT_UUID
```

Export the version created by the conversion, restore it as the routine, and publish it as the routine's owner:

```bash
daimon workflows export WORKFLOW_UUID --tenant TENANT_UUID --version 1 --out routine.yaml
daimon workflows update WORKFLOW_UUID routine.yaml --tenant TENANT_UUID
daimon workflows publish WORKFLOW_UUID --tenant TENANT_UUID --as OWNER_UUID
daimon workflows to-routine WORKFLOW_UUID --tenant TENANT_UUID
```

A routine can be restored only from its own published workflow shape. Resume delivers work the workflow already decided.

## Review and delivery

The routine reads discovered mail with `lead_intake_read_source` and submits its decision with `lead_intake_submit` using the immutable message ID. The workflow decides each mail in its own step. Both paths see mail text and attachment names and kinds. Attachment contents remain unread.

The intake skill rejects unrelated or unsafe mail as `other`, with a short reason. Daimon verifies the source, mailbox and quoted evidence. If the sender or company is unclear, the mail waits for a person without posting or archiving.

Accepted leads are posted in a private channel thread. The dossier may include research, translation and a draft reply. Only configured user IDs can be pinged, and attachments are discarded. Daimon archives email after the dossier is posted.

Mail classified as `other` is held unread when it contains a part the deciding step could not read. Images, calendar invites, signatures, keys and contact cards do not trigger this hold when their type and names use plain mail headers and agree. Unread parts with unusual or damaged headers, including encoded names, are held. An octet-stream part is ignored only if named, with picture, calendar, contact-card or `.p7s` suffixes on all names. Delivery reports and read receipts do not count when walked, even with returned mail inside. Unnamed text alternatives do not count when the step read another form.

A contract sent as a photo with plain mail headers is judged from the text alone. The hold protects ordinary mail from unread archiving. Crafted mail can bypass it. A part without a declared type counts if the deciding text omitted it. Intake marks other non-lead mail read and archives it unless policy keeps the sender's mail in the inbox. Mail already classified as `other` and waiting to be archived follows its recorded decision.

A later message from an address already associated with a lead still on record joins that lead's thread and creates no CRM record. A manual registration or another team's enquiry starts a separate thread. Company domains, contact addresses and project descriptions are matched conservatively; conflicts wait for a human selection.

When `--deals-from-posts` is on, intake waits for the deal associated with the Discord post and does not create one itself. An uncertain CRM write remains pending until recovery finds the remote result. An uncertain Discord post is checked against channel history or resolved by a person; Daimon does not blindly post it again.

`lead_intake_submit` and `lead_intake_resume` record and recover work. `lead_intake_resolve` records an authorized person's evidence and exact CRM selections before resuming. `lead_intake_get`, `lead_intake_list` and `lead_intake_health` provide private readback. Lists paginate with `after_id` and omit unreadable records; health reports aggregate counts. Every submission that stores nothing receives a reason code.

`lead_intake_decide` ends mail steps on Managed Agents. The run view omits plan prose, arguments, output and summary; an ordinary mail’s reason stays in its intake record. The model reads mail; provider logs and later error reports are outside this limit. Other providers and self-hosted harnesses stop the step before reading mail. Both `lead_intake_read_source` and `lead_intake_decide` return the same fixed sentence for malformed arguments to every caller, preventing quoted mail content.

Research stores up to five dossier lines.

## When intake needs a person

`daimon leads policy` sets notice owners. The routine or workflow owner is the default. DMs omit mail text.

| Notice | Action |
| --- | --- |
| A shared-inbox message needs review. | Review it in Gmail. Intake leaves it unread. |
| A lead needs review. | Open its private thread from the notice and ask Daimon to review it. If there is no thread, use `/leads` in the configured channel. |
| A routed enquiry needs review. | Review it in the route's private channel. Make sure Daimon can post there. |
| Messages remain undecided or recent runs fail. | Check the routine or workflow run and the intake health report. The message remains in the inbox while it waits. |

A workflow can send named recipients a private mailbox link. Check their mailbox access. Mail stays unread. Daimon keeps no intake record, text or reason.

```bash
daimon leads policy TENANT_UUID --held-owner legal=USER_ID[,USER_ID]
```

Naming a kind replaces that kind's whole list. Clear with `--held-owner legal=`. An empty list uses the usual owners.
Routine submissions use the ordinary hold path.

Switch this on in this order. 1. Every worker and server runs a release with this option: an older one ignores the list. 2. Name the recipients. 3. Republish the lead intake workflow when convenient.

Name recipients for a held kind only on a release that builds the deciding step's session from its terms and signs its credential as content-free. Until then leave the recipients empty: the kind is stored as an ordinary held record and no private link is sent.

The decide tool itself tells each deciding step when a hold is legal, so a run of any workflow version, a redriven run included, reads that rule from the running server. A published workflow keeps the skill text it was published with; republishing gives it the updated skill, which repeats the tool's rule beside its other guidance. The deciding agent chooses the kind, as it chooses lead or not: a legal review it records without the kind is an ordinary hold that readers of the configured channel can see.

Before you return to an older release, pause the workflow and cancel any active run; resume it after you are back on a release with this option. Holds already made stay private. An older `daimon leads policy` command removes the list when it saves, so check the list after an upgrade.

A claim spends an attempt even if sending stops. Retries reuse the delivery identifier. List final refusals and deliveries unconfirmed after five attempts.

```bash
daimon leads held-issues TENANT_UUID
```

Ordinary notice owners need channel access and [Direct messages](direct-messages.md). Workflows send one card per failing streak. Check the run and intake health before retrying.

```bash
daimon workflows runs --tenant TENANT_UUID --workflow WORKFLOW_UUID
daimon workflows redrive RUN_UUID --tenant TENANT_UUID
```

Pausing stops future runs. Active routines finish. Cancel active workflow runs separately. Undecided mail waits until its discovery expires.

## Who can read a lead

<a id="who-can-read-a-lead"></a>

A lead's readers are fixed when it is captured: the people who can read the configured Discord channel and its thread. Every read checks current tenant admission, agent access, live membership, and native channel permissions. The default role must not have access to the private destination. Once a dossier thread exists, or may exist after an uncertain thread creation, the same checks apply to that thread. Private threads also require membership or Manage Threads.

The rule covers `lead_intake_get`, `lead_intake_list`, `lead_intake_resume`, `lead_intake_resolve`, `/leads`, and approval-card details. An agent restricted to its own channel cannot read a lead from another channel, even in an administrator's DM. An administrator does not bypass the rule. Changing the configured channel later does not move earlier records; their original readers remain in force.

An unclassified discovery stores an encrypted message ID, digest and timestamps. Its source text and health are read under the channel configured at the time of the read. Submitting the discovery fixes the new record's readers to that channel. Manual sources must be explicitly registered by their authenticated author. Isolated sources cannot be exported. Intake rechecks the destination and agent policy before each effect.

Resolution requires a configured resolver or a current core-role member. Server-admin status alone is not enough. Only the named routine, with a live server-issued execution grant, can submit or resume on a schedule; routines cannot resolve records. A successful scheduled turn does not prove that the scan or lead completed. Check review and error state before notifying an owner, and use only opaque IDs and private links.

`/leads` privately lists records the member may read. Opening one shows its status and thread link. To resolve an uncertain starter post, an authorized resolver can select a verified Daimon message ID or confirm absence after ten minutes and a successful candidate scan. Remaining candidates prevent a repost.

Human resolution requires an approval card even when third-party tool safety is disabled. The card displays the intake ID, selected CRM records and confirmations in every state. If the selection cannot fit on the card, the call is denied. Details are loaded from the live record after authorizing the clicker; the card does not cache evidence. The resolver must be able to read the lead, and the handler checks the live gated session before committing. A routine submit or resume cannot use the resolution grant.

Lead lists apply live authorization before counting the visible page limit. Hidden records do not consume a page or become cursors. Batch resume also authorizes discovery readback under the current channel, even when no pending leads exist.

## Retention and deletion

Lead text, names, research, draft and resolution evidence are encrypted for up to 90 days. Reconstructed raw email, without attachments, expires after seven days. Operators can shorten both periods. The scheduler erases expired content independently of mailbox activity. Reads hide expired evidence immediately, and resume also enforces erasure.

After expiry, Daimon keeps a tenant-scoped source digest and minimal ledger metadata so the same email is not processed again. Effects, remote IDs and resolution audit are erased with the content. Tenant deletion removes intake storage. Account privacy deletion removes that actor's submitted evidence and local audit/effects while retaining a replay tombstone. Erasure does not wait for Discord; one content-free card already past its final check may still arrive.

A direct submit of mail that expired before a decision is dropped, even if it was ordinary mail. The expired ledger marks that mail as already seen.

Deleting a local record does not delete its Discord or CRM copy or historical backups. Apply the deployment's backup expiry policy and delete provider copies by their recorded remote IDs before erasing local content. Intake content is not put in memory, cards or public artifacts.
