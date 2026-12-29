# GitHub access by person

## Limit each person to their own GitHub access

### What On does

**Personal GitHub access** is not in use yet. Keep the switch Off.

An admin can turn it on for one agent. Each request gets only connected
repositories the asking person's GitHub account can reach, within the workspace
and agent limits. Public repositories remain readable without an account.
Agents with multiple GitHub installations allow write access only. Access
removed on GitHub stops reaching new requests within about an hour, never
immediately.

When the switch is On, the key file Daimon gives an agent leaves out saved
keys that hold a GitHub token.
A conversation that began before the switch was turned On can still hold its
earlier file. Keep the switch Off until old conversations are ended.

Skill text imported from a repository stays readable by everyone who can call
the agent. What an agent wrote into a chat stays in the chat. Existing
conversations keep work they already read.

### What a person sees

When Daimon cannot identify a person's GitHub account, it asks them to link it.
If the access check is still running, the request waits and
continues after the check finishes. A person whose account lacks the access can
link another account. If the agent needs a repository added, Daimon asks an
admin. A workspace read limit is shown to the person with a direction to ask
an admin to change the limit. The request continues after an admin adds a
repository, then Daimon checks the person's access again.
