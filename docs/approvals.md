# Approvals

A confirmation card lets the requester review a tool call before it runs. This page covers when Daimon asks, who can
answer and where an admin sets it. [Permissions](permissions.md) covers the rules
for who may read and write where.

## When Daimon asks

When a connected tool requires approval in chat, the agent posts an **Approve** card first. The card names the action and who may answer, with
the details behind a button. Only the requester can press Approve or Deny, and the
card expires after ten minutes. Stopping the turn cancels it, so a late Approve runs
nothing.

Daimon always asks for its own confirmed actions and permission changes.
[Publishing](permissions.md#publishing) requires confirmation in restricted sessions. For ordinary third-party writes, enable [Tool safety](https://pymc-labs.github.io/daimon/features/) at the deployment level. Reads usually run without a card. An [explicit ask rule](permissions.md#agent-tool-rules) can require a card even for a read.

When you mention a Claude agent in an eligible public Discord thread, it can
ask you to approve a change to connected data. The card shows the proposed
change and updates with the result. In a thread, these changes always need a
card. Slack and Teams have no cards for these changes. In a private Discord
chat, a Claude agent can save a Gmail draft without a card.

## Ask or allow writes

The **Approvals** feature has two values. **Ask** is the default and posts the card
for a third-party write. **Allow writes** lets the write run without a card, so use it
only for agents and places you trust.

It is set at the workspace, agent, channel and thread levels, and the most specific
choice wins. Only a chat admin or the operator can change it, and each change
rechecks their standing and is audited. Allow writes covers chat replies only.
Routines and watches follow the [unattended rule](unattended.md#how-tool-calls-are-decided).

## Approvals per agent

An agent's own Approvals sits between the workspace and the channel. One agent can
Allow writes while the rest Ask, and a channel or thread setting still wins. When an
agent asks another agent, a write skips its card only if both agents' Approvals values
allow writes. See [Helpers and handoffs](helpers.md).

```bash
daimon features set approvals off --tier agent --agent NAME --reason "trusted agent"
```

A deleted agent's value is cleared with `--agent ID`. Admins may also set it in
`/settings`, or by asking an agent behind a Confirm card.

<!-- knowledge: web -->
The web app sets it too.
<!-- /knowledge -->

## Approvals in direct messages

A direct message has no channel or thread, so it ignores Approvals and asks before
every write. Turn on **Approvals in direct messages** (`dm_approvals`) at the
workspace level, and a DM follows its agent's Approvals value, or the workspace's
when the agent has none.

```bash
daimon features set dm_approvals on --tier workspace --reason "DMs follow approvals"
```

On Discord the card appears in the DM, and only the sender can answer. Slack and Teams
DMs have no card, so a write that needs approval is refused there. Only a native
platform admin or the operator can change this setting. See
[Direct messages](direct-messages.md).

## Other approvals

- **Watches** ask the owner to approve creating, resuming and editing, unless an
  admin sets `watch_approval` to skip. See [Watches](watches.md#manage-watches).
- **Long jobs** show the command and limits on the card. See [Long jobs](long-jobs.md).
- **Always allow.** A current admin may press it on a write card to save an
  agent-wide allow. See [Permissions](permissions.md#agent-tool-rules).
