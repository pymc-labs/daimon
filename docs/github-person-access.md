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

### What a person sees

When a request needs a repository Daimon cannot reach for that person, it explains
the gap in the conversation. In Discord and Slack, the person can choose **Link
GitHub** and sign in with their own account. Daimon continues the waiting request
when the check finishes. A person can also open the GitHub page and link before
making a request. In Teams, ask an admin to connect the person's GitHub username.

<!-- knowledge: web -->
In the web app, ask an admin to connect the person's GitHub username.
<!-- /knowledge -->
