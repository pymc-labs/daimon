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
