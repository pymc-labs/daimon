# Who can read a lead

A lead holds a client's email and research, so its readers are as narrow as the
sales channel it was captured for. This page explains that rule. Setting lead
intake up is on [Lead intake](lead-intake.md).

## The rule

A lead's readers are fixed when it is captured. The record keeps the guild and
sales channel configured at that moment, in plaintext that survives erasure and
expiry. Every read of the record then needs, live:

- ordinary intake admission: live membership, invoker admission and the
  configured agent (for a resolution, also the resolver grant);
- native **View Channel** and **Read Message History** on that sales channel,
  which must still hide from the default role;
- once a dossier thread exists, or may exist after an uncertain creation, the
  same on the thread, plus membership (or Manage Threads) for a private thread;
- the tenant's channel rules for the sales channel and the thread, judged for
  the executing agent and where it runs. An agent kept to its own channel reads
  no lead from anywhere else, including an admin's DM. There is no admin bypass.

One rule decides every reader: `lead_intake_get`, `lead_intake_list`,
`lead_intake_resume`, `lead_intake_resolve`, the `/leads` queue and an approval
card's Details. Changing the sales channel later never moves past records: they
stay readable only by people who can read the original channel's history, and
the new channel's members cannot read them. Live permission changes can still
narrow access, exactly as for the channel's own history.

An unclassified discovery stores no message content (only an encrypted message
ID, a digest and timestamps), so `lead_intake_read_source` and
`lead_intake_health` are read under the sales channel configured at the time of the read. Submitting
a discovery fixes the readers of the new record to that channel.

All tool access requires the configured agent, tenant and live Discord
membership, ordinary tenant invoker admission and access to the sales channel.
Manual sources must be the authenticated author's own explicit registration.
Isolated sources cannot be exported. Destination/category and agent policy are
rechecked before each effect, with no public fallback.

Resolution additionally requires a configured sales-resolver user or a current
core-role member. Server admin status alone does not grant resolution. With
`invoker_admin_bypass` off, an admin still needs ordinary invoker admission.
Only the named routine with a live server-issued execution grant can perform
scheduled submit/resume; routines never resolve. A successful routine turn is
not proof that a scan or lead completed. Inspect review/error state and alert
only authorized owners with opaque IDs and private links.

Discord's `/leads` command privately lists the sales channel's pending records
the member may read. `/leads intake_id:UUID` shows one record's status and
thread link, or a refusal. Review decisions continue in an authorized
conversation.

For an uncertain Discord starter, an authorized resolver can select a verified
Daimon message ID, or confirm absence after at least ten minutes and a successful
candidate scan. Absence with remaining candidates cannot authorize a repost.

Human resolution requires the requester's approval card, even when third-party
tool safety is disabled. The card shows the intake ID, each selected company,
contact, deal and starter ID and both confirmations in every state, so the
approved selections stay visible after the answer; a selection too long to show
denies the call.

Details loads the live record after authorizing the clicker on every click and
sends it privately in pages. The card caches no evidence; erased, expired or
missing records show “not available”. Review the live record before approving
the visible selections. The resolver must also be able to read the lead, and the
handler verifies the live gated session before committing. Routine submit/resume
gets no resolution grant through that card.

Interactive intake calls require an attended origin bound to the calling
session's signed execution grant; a missing or ambiguous binding refuses the call.

Lead lists apply live read authorization while traversing the store query, before
counting the visible page limit. Hidden records do not consume a page or become
pagination cursors. Batch resume also authorizes mailbox discovery readback under
the current sales channel, including when no pending leads exist.
