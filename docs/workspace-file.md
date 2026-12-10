# Workspace file

A workspace file holds a workspace's groups of people and who reads each add-on's shared
results. A group holds records and results only in a DM of a member, or in a room whose
readers are all members. You write it, see who gains and who loses access, then apply it. The applied
revision in Daimon's database is the authority, not the file on your disk.

Only an operator changes the file, with the `daimon workspace-file` commands. Nothing in a
chat app changes it.

While [Server history](features-capabilities.md#server-history) and
[Add-on tools](features-capabilities.md#add-on-tools) are both off for a workspace, nothing
reads its file, and each command says so in one line. The commands work either way, so you can
prepare a file first.

## What the file holds

The file is YAML. A line Daimon does not know is refused, never ignored.

```yaml
workspace: discord:100        # the chat install, as <platform>:<external id>
parent: 1                     # the revision this follows; leave out for the first
groups:
  finance:
    people: [alice, "discord:1234567890"]
tool_families:
  - key: notes
    connection: notes-demo
    readers:
      deals: {groups: [finance], why: finance reads the deal sheets}
```

Name a person by their username, or by their platform id as `discord:<user id>`. A
username can change and be reused, so a platform id is the safer form. Export writes
platform ids for you.

A family's `connection` names the operator's connection for that workspace. The file never
holds an address or a credential.

Some lines belong to another setting, and the file refuses them with the command to use:

| Line | Set it with |
| --- | --- |
| `staff` | `daimon tenants access-policy set --internal-role` |
| `team_rooms` | `daimon channels team-room set` |
| `sealed_rooms` | `daimon channels rule set` |

A group's `roles`, a family's `users`, `closed_rooms`, `sources`, `shared_accounts` and
`domains` are refused as not supported yet.

## Plan, apply and export

1. Plan the file. It prints whom each name means, each gain and loss, and a digest.
   Nothing changes.

    ```bash
    daimon workspace-file plan org.yaml
    ```

2. Apply it. It first names the workspace it changes. A plan that gives anyone access needs
   the digest the plan printed. A plan that only removes access applies without one.

    ```bash
    daimon workspace-file apply org.yaml --confirm 3f9a0c1d2e4b5a69
    ```

3. To change the file later, export the applied revision, edit it, then plan and apply it.

    ```bash
    daimon workspace-file export discord 100 > org.yaml
    ```

Export starts with a line saying that channel rules, team rooms and roles are set elsewhere.
It writes each person as their platform id, with their name as a comment.

## When apply refuses

Apply plans the file again and compares the digest. It refuses when the result has moved
since you planned, and changes nothing. Plan again, read the plan, and confirm its digest.

- Someone else holds a username the file names. The plan shows a loss for the old person
  and a gain for the new one.
- Another revision was applied first. Set `parent` to the revision the plan names.
- A username was never seen, or more than one person holds it in any case. Write their platform id instead.
- A platform id has no account in this workspace.
- A person's account was deleted after you planned.

When a person's account is deleted, Daimon removes them from every revision of the file. Each
revision keeps its number and is marked as changed by that removal; nothing else changes one.
