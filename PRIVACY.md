# How Daimon handles data

Daimon is self-hosted software. Each deployment has an operator who runs it,
holds the Anthropic API key and controls the database. This page describes
what the software stores, for how long, and what you can do about it.

An operator publishes their own privacy policy and terms for their deployment.
They set [`DAIMON_PRIVACY_POLICY_URL`](docs/configuration.md#daimon_privacy_policy_url)
and [`DAIMON_TERMS_URL`](docs/configuration.md#daimon_terms_url), and the web
app and the privacy panels link to them. Ask the operator about anything
specific to a deployment.

## What is stored

For each tenant (a Discord server, a Slack workspace, or the Microsoft 365
organisation a Teams deployment serves), Daimon stores:

- **Configuration.** The installed agents, environments and skill bindings.
- **Thread mappings.** Which Discord thread, Slack conversation or Teams chat
  maps to which Managed Agents session, so conversations continue.
- **Shared conversation journal.** Daimon's own copy of conversations on its
  provider-neutral path, including stored messages and tool results, and the
  stored history of conversations with Gemini agents.
- **Changes to company data from your own app.** What an agent prepared for you
  to confirm: the exact values, the words you were shown, when you confirmed and
  how it ended.
- **Private chat context.** When an admin enables DM conversations, the
  selected workspace, an excerpt of the channel conversation and the 12 most
  recent private messages, up to 16,000 characters each. Both go to the agent
  with each private message. `/dm-me` replaces that copy.
- **Files you let Daimon edit.** The file's title and ID, when you allowed it and
  how it ended, and the time and outcome of each edit.
- **Names.** The display name and username each platform last sent for a
  person, and the last name of each channel.
- **Teams installations.** The ID, group ID and name of each team the app is
  added to, and the ID of each 1:1 or group chat it is added to. Channel history is read through Microsoft Graph when a turn needs
  it and sent to the agent with that turn. Daimon keeps no copy.
- **Usage and billing.** Turn counts and credit records that enforce the
  operator's limits. Promo code redemptions record the redeeming account.
- **Security audit.** Tool names, outcomes, reason codes, timestamps and
  tenant, account, platform-user and agent identifiers. Arguments, messages,
  credentials and response bodies are excluded. For a workflow step that decides
  a mail, only the names of the tools made for such steps are kept; any other
  name it calls is recorded as `unlisted_tool`.
- **Calls to company data.** For each call to a signed company-data server: the
  time, the tool, the account, agent and routine identifiers, whether it came
  from a room, a private chat or your own app, how it ended and how long it
  took. Arguments, answers, file names and room names are excluded. Deleting
  your account removes your identifier from these rows.
- **Failure records.** When an answer, direct message, routine, delivery, watch
  or follow-up fails: the kind of failure, a short reason code, the time, and
  the agent, routine, channel and account identifiers. Messages, tool
  arguments and credentials are excluded. Only workspace owners and admins
  read them.
- **Monitored conversations.** When an admin monitors an agent, what people
  ask it in direct messages, web chat and MCP, and its answers. Over MCP also
  the name, time and outcome of each other tool a person calls on that agent,
  never what the call sent or returned. Only workspace owners and admins read
  them, not an agent's owner. The privacy panel in Discord, Slack and Teams
  says so.
- **Credentials.** Bound external credentials, such as a GitHub token,
  encrypted at rest. A secret one person shares with another is kept
  encrypted until it is revealed or expires; a record of the share stays.
- **Delivered files.** For each file an answer delivers: its name, size, where
  it landed and who asked. With Newest copy only on, a Discord file replaced by a
  newer version is kept so its button can hand it back, until the workspace is
  deleted.
- **Feedback and support notes**, and **uploads** you attach to a chat.
- **Hosted artifacts.** Reports and notebooks an agent publishes. Blogs are
  public pages that stay until someone deletes them. Charts in an
  artifact are kept in the operator's object storage.

The conversations themselves run in Anthropic's Managed Agents service, which
holds the full transcript. A server admin can also turn on agents that run on
OpenAI or Google (Gemini); only then do those providers receive that server's
conversations, and the connector data an operator allows them, and store them
under their own terms. Daimon's own copies are the journal, private chat
context and monitored conversations above.

## What the agent's tools receive

A connected service can keep its own copies of requests and results.
Check its access and retention rules before connecting it. A signed connection
can share caller and conversation details with the receiving server.

With per-turn context on, each chat message addressed to the agent is also
sent to the agent's MCP servers. That covers servers connected with a shared
token that offer a context tool. The message goes without mentions and with an
opaque id for its thread. Their answers go into the message the agent receives,
like a tool result. This is on by default. An operator turns it off with
`DAIMON_FEATURES__MCP_BRIEFING=off`.

## How long it is kept

Daimon deletes records past these limits. An operator changes each one with
the setting linked in the table; `0` keeps the records, except for Gemini
history, monitored conversations and failure records, which always expire. A
completed MCP sign-in request stays until the person is deleted or the
workspace retired.

| Records | Kept | Setting |
| --- | --- | --- |
| Security audit, secret share records, agent posts and delivered file records | 90 days | [`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](docs/configuration.md#daimon_retention__security_audit_days) |
| Web audit and channel changes | 90 days | [`DAIMON_RETENTION__ADMIN_HISTORY_DAYS`](docs/configuration.md#daimon_retention__admin_history_days) |
| Finished jobs, compute and routine output | 90 days | [`DAIMON_RETENTION__JOB_OUTPUT_DAYS`](docs/configuration.md#daimon_retention__job_output_days) |
| Resolved credential and GitHub access requests | 90 days | [`DAIMON_RETENTION__ACCESS_REQUESTS_DAYS`](docs/configuration.md#daimon_retention__access_requests_days) |
| Thread mappings, turn outcomes, the shared journal, private chat context, web threads, and agent chat conversations with their charts | 365 days after last activity | [Conversation history kept](docs/features.md#conversation-history-kept) |
| Gemini conversation history | 30 days after last activity | [`DAIMON_GEMINI__RECORDS_RETENTION_DAYS`](docs/configuration.md#daimon_gemini__records_retention_days) |
| Monitored conversations | 90 days | [`DAIMON_MONITORING__RETENTION_DAYS`](docs/configuration.md#daimon_monitoring__retention_days) |
| Calls to company data | 90 days | [`DAIMON_RETENTION__COMPANY_DATA_CALLS_DAYS`](docs/configuration.md#daimon_retention__company_data_calls_days) |
| Failure records | 30 days | [`DAIMON_OPS_EVENTS__RETENTION_DAYS`](docs/configuration.md#daimon_ops_events__retention_days) |
| Deleted web threads | 30 days | [`DAIMON_RETENTION__DELETED_THREADS_DAYS`](docs/configuration.md#daimon_retention__deleted_threads_days) |
| Finished task requests | 30 days | [`DAIMON_RETENTION__TASK_CONTINUATIONS_DAYS`](docs/configuration.md#daimon_retention__task_continuations_days) |
| Changes to company data confirmed in your own app: the values and the answer | 24 hours after the change ended | Fixed |
| The same changes: who, when, which tool and how it ended | 30 days after the change ended | Fixed |
| The token of a tool-server sign-in that did not finish | 24 hours | Fixed |
| Uploads with no owner (routine files awaiting delivery: 7 days) | 24 hours | Fixed |
| File and team lookups for a change you may ask for | 30 minutes, then deleted within about an hour | Fixed |
| A permission to edit a file, and the record of its edits | 24 hours after it ended; it lasts at most 30 minutes | Fixed |
| Feedback and support notes | 365 days | [`DAIMON_RETENTION__FEEDBACK_DAYS`](docs/configuration.md#daimon_retention__feedback_days) |
| Channel names | 365 days after last seen | [`DAIMON_RETENTION__CHANNEL_NAMES_DAYS`](docs/configuration.md#daimon_retention__channel_names_days) |
| Reports | 365 days after last update | [`DAIMON_REPORT__RETENTION_DAYS`](docs/configuration.md#daimon_report__retention_days) |
| A workspace's data after uninstall | 30 days after uninstall | [`DAIMON_RETENTION__ARCHIVED_TENANTS_DAYS`](docs/configuration.md#daimon_retention__archived_tenants_days) |

A workspace whose app is uninstalled (on Teams, from its last team and chat)
is retired after that time: its data, Anthropic sessions, environments,
memory, credentials and their vaults, skills, reports and notebooks are deleted, in batches
that an interrupted run resumes. Its Anthropic agents are archived, as
Anthropic offers no way to delete them. Usage not yet settled delays it. Reinstalling before then keeps
everything. Reinstalling during a retirement stops it: what was not yet
deleted is kept, and the Anthropic cleanup still queued is abandoned. An
Anthropic resource whose deletion keeps failing is given up after 12 tries.

Conversation history is on by default. An operator turns it off with
`DAIMON_FEATURES__CONVERSATION_RETENTION=0`, and a workspace admin can shorten
it in `/settings`. When a shared thread's conversation is removed, its
Anthropic vault of shared tool tokens is deleted too.

When a workspace is retired, its billing, usage and support-credit records
are kept for accounting without the account or thread they came from. Usage
keeps no person. A support request keeps only a one-way hash of its
requester's platform id, so after a reinstall the workspace keeps its balance
and each person keeps the support credits they spent. Per-person support limit
settings are deleted. Notebooks keep the expiry
they were published with, at most 365 days.

Blogs are public pages someone published on purpose, so they have no expiry.
They stay until deleted, or until the workspace that published them is
retired, if the host recorded it. Charts in an artifact sit in the operator's
object storage, which Daimon does not purge. Operators should set a lifecycle
rule on that bucket to match their retention.

## Your rights via `/privacy`

On Discord, run `/privacy` in a server where your account is linked, or in a
direct message with the bot, which lists every such server. On Slack, run
`/privacy`. On Teams, send `privacy`; the bot replies in your private chat.
You can:

- **View** who stores what about you: Daimon, Anthropic and any other provider
  an admin turned on, and whether admins monitor agents in that workspace.
- **Export** a summary.
- **Delete** your account and its linked personal records.

Deletion covers every server, workspace and organisation linked to your
account in this deployment. Daimon also deletes your data at Anthropic, except
what the list below says stays.
First go the vaults, with your tool-server sign-ins and copies of agents' shared
keys, including vaults Daimon no longer uses. Your conversations go afterwards,
because finding them can take some minutes. That includes conversations Daimon
had archived. Daimon tells you what it is still deleting, and tries again if that
fails. That includes your conversations stored at OpenAI, which Daimon keeps
trying to delete until OpenAI no longer has them. If an OpenAI key is no longer
set, they wait for the operator to set it again.
Daimon does not yet delete your conversations stored at Google, so Google keeps
them for its own retention period.

Deletion removes your stored name, your private conversations with the
routing records behind them, the records admins can read for a monitored
agent, the failure records tied to your account, your skill records and your
personal agent memory. It removes your links to a company email, a GitHub
account and other accounts. In the same workspace, it also removes the same
link where it waits for a chat ID that has no Daimon account yet. It clears your
account and platform-user identifiers from security logs and your link to promo
redemptions. Stored notes are not shown in chat, the web app or personal-data
tools. You can clear your own notes with `forget-mine` in chat or the forget
action on your profile. Deleting your account removes them too.

## What stays after deletion

- **Billing and usage records.** Deleting your account leaves them as they are,
  so they can still hold your platform user ID and conversation ID. They lose
  them only when the whole workspace is retired.
- **Shared conversations.** Messages you wrote in a thread other people still
  use, and the requests you made there. The panel counts them before you
  confirm.
- **Shared agents.** Their notes may mention you. Records they own stay, with
  the link to your account cleared.
- **Anthropic.** Uploaded skill files stay. Conversations stay if Anthropic
  keeps refusing to delete them; the operator can remove them.
- **Hosted artifacts.** Reports and notebooks expire on their own schedule.
  Blogs stay until deleted. Charts stay in the operator's object storage until
  its lifecycle rule removes them.
- **GitHub.** The authorization stays on your GitHub account. Revoke it in
  GitHub.
- **Feedback and help requests** from a workspace not linked to your account.
  Ask the operator to remove them.
- **Security logs.** The remaining detail expires under the retention above.
- **Server membership.** Who the chat platform lists as a member of a server or
  workspace: your platform user ID, whether you are an admin there and, on
  Discord, your role IDs. Deleting your account leaves it, because the platform
  would list you again at the next reload. It is removed when the platform
  reports that you left, or when the whole workspace is retired.
- **Access policy history.** Daimon keeps a numbered record of each change to
  who can use what. It can hold who made the change, a note they typed and who
  they say approved it. Deleting your account removes your link to changes you
  made and the notes you typed. A note another admin typed may name you; it
  stays until the whole workspace is retired.

Operators include audit records in an export with
`daimon audit list TENANT_UUID --account ACCOUNT_UUID --json`, paging with
`--limit` and `--offset`. The privacy panels do not deliver that JSON.

## Data isolation

Daimon keeps settings and conversation records separate for each server,
workspace and organisation. Your account can link identities across these
places, and privacy summaries and deletion cover the linked identities. One
operator may use the same Anthropic API key for several workspaces.

## Operator responsibility

The operator controls the Anthropic API key, the database and the
infrastructure. Direct data questions about a deployment to its operator, not
to the Daimon project.
