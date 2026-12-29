# GitHub access by person

## Limit each person to their own GitHub access

### What On does

An admin can turn on **Personal GitHub access** for one agent. Each request
gets only connected repositories the asking person's GitHub account can reach,
within the workspace and agent limits. Public repositories remain readable
without an account. Agents with multiple GitHub installations allow write
access only. Access removed on GitHub stops reaching new requests within about
an hour, never immediately.

Skill text imported from a repository stays readable by everyone who can call
the agent. What an agent wrote into a chat stays in the chat. Existing
conversations keep work they already read.

## For operators

Run the access report before turning on Personal GitHub access for an agent:

```bash
daimon github people report --tenant <workspace-id> --agent <agent-name>
```

Add `--json` for structured output. The report lists each person's current access,
what On would give, and repositories whose access would drop. People whose GitHub
answers are incomplete appear as **not checked yet**, separate from losses. It
also lists paired people, routine owners, agent key makers,
workspace workflow run-as accounts, shared threads, withheld key names, private
repository skills, installation limits, and the answers needed to keep access warm.
An unknown installation limit appears as `null` in JSON or `None` in the text report.
An unknown skill source appears as not checked yet.

The 13,500-answer warm limit and half the GitHub-reported hourly limit for cold
answers are arithmetic ceilings. Cold-fill time and fetched answers appear only
after a fill with cold fetches completes during the report. Otherwise, they say **not measured**.
The report counts conditional refreshes separately from cold fetches.
Measured warm capacity and its rollout comparison also say **not measured**.

With the switch On, a session's keys file omits GitHub credentials. This covers
the standard GitHub key names and recognizable GitHub token values. A token
hidden inside another encoding is not detected. Report only keeps current key
delivery while showing what On would withhold.
