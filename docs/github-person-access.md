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
keys that hold a GitHub token. A conversation that began before the switch was
turned On can still hold its earlier file. Keep the switch Off until old
conversations are ended.

Skill text imported from a repository stays readable by everyone who can call
the agent. What an agent wrote into a chat stays in the chat. Existing
conversations keep work they already read.

### What a person sees

When Daimon cannot identify a person's GitHub account, it asks them to link it.
If the access check is still running, the request waits and
continues after the check finishes. A person whose account lacks the access can
link another account. In a room, Daimon asks an admin to add a repository the
agent needs. In a direct message, the card tells the requester what to ask an
admin for; Daimon contacts nobody. A workspace read limit tells the person to
ask an admin to change the limit.

The request continues after an admin adds a repository. Daimon then checks the
person's access again.

## For operators

Run the access report to see what Personal GitHub access would change for an agent:

```bash
daimon github people report --tenant <workspace-id> --agent <agent-name>
```

Add `--json` for structured output. The report lists each person's current access,
what On would give, and repositories whose access would drop. People whose GitHub
answers are incomplete appear as **not checked yet**, separate from losses. It
also lists paired people, routine owners, agent key makers, workspace workflow
run-as accounts, shared threads, withheld key names, non-public repository skills,
installation limits, and the answers needed to keep access warm. For agents with
multiple GitHub installations, On counts write access only. The report first
refreshes GitHub answers within the shared budget, then reads without database writes.

An unknown installation limit appears as `null` in JSON or `None` in the text
report. An unknown skill source appears as not checked yet.

The 13,500-answer warm limit and half the GitHub-reported hourly limit for cold
answers are arithmetic ceilings. Cold-fill time and fetched answers appear only
after a fill with cold fetches completes during the report. Otherwise, they say
**not measured**. The report counts conditional refreshes separately from cold
fetches. Measured warm capacity and its rollout comparison also say
**not measured**.

The detector covers standard GitHub key names and recognizable GitHub token
values. A token hidden inside another encoding is not detected. Report only
keeps current key delivery; run the report to see which keys On would withhold.
