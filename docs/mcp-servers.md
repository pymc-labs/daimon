# MCP servers

Agent and deployment admins can connect Notion, Linear and other MCP servers and configure
sign-in where needed.

## Connect a server

Ask the agent to connect a server. Only you can open its card. A server admin adds servers to
shared agents. Anyone can sign in to a server already connected. Connect repos through
[GitHub](github.md) without a token.

- **Servers that take a bearer token (Linear).** You get a private token form.
  Daimon checks the token with the server before storing it. Everyone using that agent shares it.
- **Servers that sign people in through a browser (Notion, Slack, Atlassian).**
  Follow the sign-in link. Daimon registers an OAuth client or uses yours (see below).
  Approve in the browser to save the grant in your vault. Each person connects their own account.

The sign-in routes are `{origin}/oauth/mcp/start` and
`{origin}/oauth/mcp/callback`. [`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url)
must be reachable from a browser, and
[`DAIMON_CRYPTO__KEYS`](configuration.md#daimon_crypto__keys) must be set. If a
connection fails, the agent still answers and names the server it could not use.
Ask it to disconnect the server or connect again.

## Register a client for servers without dynamic registration

Some authorization servers, including Microsoft Entra ID, block dynamic registration.
The sign-in page reports that Daimon cannot drive sign-in. Register a client by hand and list it in
[`DAIMON_MCP_OAUTH__CLIENTS`](configuration.md#daimon_mcp_oauth__clients) with
the MCP servers it may serve. A sign-in uses the client only when the MCP server
URL is listed (compared exactly, ignoring host case, a default port and a
trailing slash) and the authorization server is the listed
`authorization_server_host`. Every other sign-in registers dynamically.

> **Warning:** List only MCP servers you trust. A listed server decides which
> scopes the sign-in asks for unless you set `scope`, and it receives the
> tokens. The list is what stops any other server from borrowing the client.

For Entra ID:

1. In Entra, add an app registration. Under **Authentication**, add a **Web**
   platform with the redirect URI `<root>/oauth/mcp/callback`, where `<root>` is
   `DAIMON_MCP__PUBLIC_URL` without the trailing `/mcp`.
2. Under **Certificates & secrets**, create a client secret and copy its value.
3. Under **API permissions**, add the delegated permissions the MCP server
   documents. Grant admin consent, or leave consent to each person if your
   tenant allows it.
4. Configure the client. Point both endpoints at your tenant, because a
   single-tenant app is refused at the `/organizations` endpoints (AADSTS50194).
   Turn `send_resource` off, because Entra rejects a `resource` parameter that
   does not match the scope's resource:

```bash
DAIMON_MCP_OAUTH__CLIENTS='[{"authorization_server_host": "login.microsoftonline.com",
  "mcp_servers": ["<mcp server url>"],
  "client_id": "<application id>", "client_secret": "<secret value>",
  "authorization_endpoint": "https://login.microsoftonline.com/<tenant id>/oauth2/v2.0/authorize",
  "token_endpoint": "https://login.microsoftonline.com/<tenant id>/oauth2/v2.0/token",
  "send_resource": false}]'
```

If the MCP server publishes no scopes, set `scope` to the scopes to request, for
Entra usually `<application id URI>/.default`. A configured client also asks for
`offline_access` when offered, so connections refresh on their own. The client
secret is copied into each stored connection, so after rotating it people
connect again.

A value that does not parse stops Daimon at startup and names the bad entry. If
the authorization server refuses the client, the sign-in page tells the person
to ask the operator. The log records `mcp_oauth.callback_failed` or
`mcp_oauth.authorization_declined`.

## Let a server verify who is calling

A remote MCP server can ask Daimon to sign each request with the calling agent,
the workspace and, for a person's turn, who asked and from which channel and
message. Daimon signs and keeps the key outside the agent's sandbox.

1. Run `daimon mcp identity-keygen`. Store the printed
   `DAIMON_MCP_IDENTITY__SIGNING_KEY` line as a secret on the MCP service, and
   give the server the public key (JWK or PEM). `daimon mcp identity-public-key`
   prints it again.
2. List the server in
   [`DAIMON_MCP_IDENTITY__SERVERS`](configuration.md#daimon_mcp_identity__servers)
   with the issuer and audience it gave you:

   ```bash
   DAIMON_MCP_IDENTITY__SERVERS='[{"name": "tools", "url": "https://tools.example.com/mcp",
     "issuer": "<issuer id>", "audience": "https://tools.example.com",
     "workspaces": ["discord:<guild id>"]}]'
   ```

3. Add `<root>/mcp-identity/tools` to the agent's MCP servers in place of the
   server's own URL, with no token. Daimon forwards each request with an
   `Authorization: Bearer <EdDSA JWT>` valid for two minutes.

See [Data servers in rooms](outside-people.md#data-servers-in-rooms).

A `door` reserves the receiver's name and lists its tools by name and kind. Permissions
default to `false`. Enabling `erasure` records applicable deletion requests.
Neither `personal_claims` nor `private_answers` alone authorizes a read.
An agent can use a data server alongside its other signed servers when each
has a registered entry with `channel_scoped: false`. Remove a signed server's
address from agents before deleting its entry.

| Permission | What it covers | Effect on receiver credentials when changed |
| --- | --- | --- |
| `erasure` | Account deletion requests | Leaves the registration used to check credentials unchanged |
| `personal_claims` | Reads by an agent that a signed-in person asks from a coding tool | Changes the registration used to check credentials |
| `private_answers` | Comparison of a shared answer with what the asker can read privately | Changes the registration used to check credentials |

Account deletion saves opted-in requests in its own transaction. The scheduler
authorizes delivery separately.

Personal reads require `door.personal_claims: true`, `channel_scoped: false`,
a registered agent and a tool declared as `read`. List one workspace as
`discord:<workspace_id>`. Use its external Discord ID in decimal digits without
a leading zero and the receiver's exact name for `server`.

In a coding tool, the agent reads as the requester. They must be signed in to the hub, belong
to the workspace and belong to a Space that attaches the receiver.

Doors are hidden from listings and the public settings dump. Keep the original
configuration for backups. A door's own address, `<root>/mcp-identity/<name>`, always
returns an empty 503. Sessions reach the door on `<root>/mcp/connectors/<name>`.

<p>Registering a door does not yet prevent another connection, including one under a different name, from sending its address an operator bearer, a signed identity, a personal, session, agent or watch token, a pasted token, OAuth codes, verifiers, refresh tokens or client secrets, requester and conversation details, wake links, message text, prompts, tool arguments or workflow and poll data.</p>
<p>Do not register a door on a real deployment until outbound information protection and the private registration comparison have both passed.</p>

The token carries these claims:

| Claim | Value |
| --- | --- |
| `iss`, `aud`, `iat`, `exp` | the issuer and audience it gave you; two minutes apart |
| `jti` | a new id on every request, so a server may accept each token once |
| `agent`, `agent_name` | the calling agent's id and name |
| `ws` | `<platform>:<workspace id>` |
| `sub` | `<platform>:<user id>` of the person who asked |
| `channel`, `msg` | the channel, thread or DM the asking message is in, and that message |
| `room` | on Discord, with `channel`: the kind of place the answer goes to |
| `room`, where `spaces` is On | for a running Discord turn that a person's own message started, in a room, thread, DM or held session: the room's kind from Spaces, or `contained` where Spaces cannot place the call. A DM held to a room signs that room's kind. Any other DM is `dm` only for a member of a Space, or for anyone while the access policy names no Space |
| `room`, when reading `spaces` fails | for that same turn: `contained`, without an admin's team mark. Other calls sign `room` as without Spaces |
| `routine` | the routine whose run posts to `channel` |
| `wake` | why a call with no new message runs |
| `rev`, `routine_name` | with `routine`: a hash of its prompt, owner, agent name and destination (none while paused), and its name |
| `owner` | with a channel or thread `routine`, or a workflow's agent step: the routine's owner or the person the run is for, not an asker |
| `chat` | `agent`, in [an agent chat](unattended.md#an-agent-chat) |

Without Spaces, `room` is `dm` for a DM. In a room it is `contained` or `narrow` as
[Rooms with outside people](outside-people.md#contained-and-narrow-rooms) defines them,
and `team` for any other room. Contained wins over narrow, and a room Daimon cannot judge
is `contained`. Daimon checks the room on every request with Spaces on or off.

When a public thread starts from the answered message, `room` judges it
while `channel` stays the message's channel, whoever opened it; a new public thread reads as its channel. A routine that posts to a
thread Daimon has not sorted yet, such as an archived one, signs `narrow`.

Signed servers receive every applicable claim and must ignore unused ones. A live routine run posting to a Discord room signs `routine`, `channel`,
`room` and `owner`. A run in its owner's DM signs
[as the owner](unattended.md#a-routine-in-its-owners-dm). Outsiders name no person.

<!-- knowledge: web -->
The web app's tool list names no person either.
<!-- /knowledge -->

Daimon signs `wake` only for these turns:

| Turn | `wake` | Signed with it |
| --- | --- | --- |
| A person's turn that their own message started, while it runs and holds its session's grant, from its first call | `turn` | `sub`, `channel`, `msg` and `room` |
| A queued turn that runs in its own thread, or a watch report in the new thread it opened | its reason: `timer`, `watch_fired`, `watch_report`, `job_finished`, `task_handoff`, `private_input_applied`, `github_access_ready` or `confirmed_call` | that thread as `channel`, its `room` judged as for a routine, no `sub` or `msg` |
| A watch report in its owner's DM | `watch_report` | the owner as `sub`, their DM as `channel`, `room: dm`, no `msg` |
| A person's turn without that grant, a helper, a timer in a DM or channel, a sender from another organisation | none | its other claims only |

Claims describe callers and grant nothing. Daimon forwards calls including writes regardless of claims.
The server authorizes reads, writes and listings. See which claims each call carries in
[Upgrade a signed server](unattended.md#upgrade-a-signed-server).

Without `workspaces`, every workspace's agents reach the server. Request bodies over 4 MiB
are refused.

A relay defaults to `channel_scoped: true`. The agent posts only in its channel
and threads, sends no DMs, and has no admin tools or long-term memory. Its
sessions are sealed to the channel.

Set `channel_scoped: false` when the server checks the asker and place on every call.
When all their relays set it, agents keep normal memory and sessions and can recall information in other channels.
Existing conversations keep their limits until `/new`. Remove the key before rolling back to a release that rejects it.

Agents on OpenAI and Gemini use the relay too, with the `mcp_connector_relay` feature on.
Daimon checks the reply's own credential and signs inside Daimon, so neither the provider nor
the model gets a second credential or the signature. The rules are Claude's, and stricter in
these ways:

- The server must name the agent in `agents`. Without a list it stays closed there.
- The caller must be proven: a person's own message, a queued turn in its own thread, or a
  live routine or workflow step that posts in a room. A held reply, a shared thread, a
  helper and a run into a private chat are refused.
- A write waits for Daimon's Approve card, and an unattended run makes only the calls its
  rules allow.

Self-hosted agents can't use the relay. `daimon mcp signed-pairs` lists each agent and server,
and whether the pair opens on OpenAI or Gemini. It only reads.

### Prepare and check a signed receiver

| Step | What to provide or expect |
| --- | --- |
| Review the tools | The receiver owner supplies one reviewed JSON file for all deployments. Keep tool order. List each irreversible write once, including an empty list when there are none. Include at least one read. Add `cards` for the writes a person may approve. Add `titles` to name a tool on the progress card. |
| Supply deployment choices | Give the receiver name, HTTPS endpoint, issuer, one workspace and distinct approved agent names on standard input. A public CA certificate is optional. Omit unused fields instead of supplying null. |
| Choose permissions | The optional `door` object accepts only `erasure`, `personal_claims` and `private_answers`. Each defaults to false. Only true choices appear in the printed entry. |
| Check the workspace | The loader accepts Discord, Slack and Teams workspace names. Signed-read placement requires Discord and the exact workspace served by the receiver. Personal reads also require a canonical Discord ID and an HTTPS application root. |
| Prepare the entry | Run with the target settings. On exit 0, review the single JSON element on standard output and the explanation and registration digest on standard error. Keep the other entries in the original server list. |
| Compare the entry | Give the exact configured receiver name and the same reviewed file. A complete report on standard output compares names, kinds, order, irreversible warnings, cards, `from_apps` and titles. Both commands check enabled registration destinations. |
| Interpret the result | Exit 0 means the entry passed or the tools matched. `--help` also exits 0 without checking. Exit 1 means a complete difference report or a registration refusal. Exit 2 means invalid input, incorrect usage, incomplete evidence or an output failure. Settings warnings appear on standard error. |
| Handle incomplete output | Check the command's own exit code before using redirected output. If either stream fails, including a detected closed pipe, the command exits 2. Discard its output and run it again with working destinations. A failed standard error stream can leave no diagnostic. |
| Before installation | A successful file check does not contact the receiver, verify saved connections or enable signed reads. Verify keys, live discovery, permissions, outbound protection and registration collisions separately. |
| Read JSON safely | Both command inputs reject duplicate members. The deployment loader validates the last value of a repeated member. |

```json
{
  "tools": [
    ["find_record", "read"],
    ["change_record", "write"],
    ["remove_record", "needs_a_person"]
  ],
  "cannot_undo": ["remove_record"],
  "cards": {
    "change_record": {
      "question": "Change this record?",
      "button": "Change record",
      "done": "Record changed.",
      "private": false,
      "fields": [
        ["name", "Record"],
        ["changes[]", "Change {n}"],
        ["changes[].field", "Field {n}"],
        ["changes[].value", "New value {n}"],
        ["changes[].value[]", "New value {n}, one of several"]
      ]
    }
  },
  "titles": {
    "find_record": "Find a record",
    "change_record": "Change a record",
    "remove_record": "Remove a record"
  }
}
```

If set, `from_apps` must classify every write.

| `from_apps` value | For | Meaning |
| --- | --- | --- |
| `everyday`, `sensitive` | `write`, `needs_a_person` | The person confirms the change in their own app. |
| `chat_only` | `write`, `needs_a_person` | The change needs a Daimon chat. |
| `file` | `file_edit`, `read` | Works on one of the person's files. Required for `file_edit`. Declaring one does not enable it. |
| `facts` | `read` | Names a file for Daimon. Hidden from agents. |

Titles use up to 40 characters from Latin letters, digits and plain punctuation.
Omitted tools show their code names spelled out. Upgrade every Daimon process
that reads the entry before adding `titles`. Older releases refuse the entry.

| Card member | Rule |
| --- | --- |
| `app_note` | Optional wording for a confirmation in the person's own app, up to 120 characters. |
| `private` | Set this to `true` to offer the write only in private Discord chats. The write still needs permission. |
| `question`, `button`, `done` | A question ending in `?`, the approving button and the words shown after success. Use letters of the Latin script, accented ones included (`Zapisz zmianę?`), digits and plain punctuation. |
| `fields` | Pairs of an argument path and its label, in display order. `[]` marks a list, whose label needs one `{n}` for the item number. |
| Labels | Two labels must differ in their letters. A different number, accent, case or punctuation is not enough, nor is `I` for `l`. |
| Coverage | Label every argument the write accepts. A list or object that can be empty or null also needs a label for its own path. An argument without a label refuses the approval. So does a request too long for the card in any later state. The refusal names the write and the reason, never a value. |
| Reserved words | Daimon adds a Cancel button and tags the asker in threads. Labels cannot read `Requester`. Buttons cannot read `Cancel`. |

For writes using a team's saved connection, put `team` on the private approval card.
Declare a `connected_teams` read taking `tool`.

```json
{"tool": "<the tool asked>", "connection": "<service name>", "teams": ["<name>"]}
```

In private chat, name a current team returned in the last 30 minutes.
Without this read, approval works as usual.

```json
{
  "name": "records",
  "url": "https://records.example/mcp",
  "issuer": "example-issuer",
  "workspaces": ["discord:19"],
  "agents": ["<approved name>"]
}
```

```bash
daimon mcp identity-entry reviewed.json < deployment-input.json
daimon mcp identity-check-tools records reviewed.json
```

### Review outstanding account erasure

Unlinking an identity, retiring a workspace or deleting it preserves applicable account deletion requests. The scheduler retries delivery after account deletion with its existing signing key. Limited startup can process enrolled or outstanding receiver work but skips regular retention.

Tenant commands warn about outstanding requests for that workspace. List pending requests with valid deployment configuration and PostgreSQL read access to `accounts` and `erasure_work`.

```bash
daimon mcp identity-erasure-pending
```

Find failures by request ID in scheduler logs. Restore the original workspace, name, issuer, HTTPS origin and `erasure` setting, or the approved signing key. Restart the scheduler.

To close one reviewed request despite unconfirmed deletion, use an interactive terminal with update access to `erasure_work`.

```bash
daimon mcp identity-erasure-acknowledge <request-id>
```

Security audit retention covers the database login, local operator label and database time recorded at acknowledgement. Shared logins cannot identify operators. An empty list cannot prove deletion.

### Servers that attribute writes to the requester

A server that trusts one key rather than a signature, and attributes each write
to the person who asked, is listed with `"auth": "bearer"` and
`"requester_meta": true`. Its key goes in
[`DAIMON_MCP_IDENTITY__BEARERS`](configuration.md#daimon_mcp_identity__bearers),
a JSON object by server name, kept apart from the server list so it can be a
secret. Because the key is shared, a bearer server must also list the
`workspaces` and the `agents` (by name) allowed to use it; any other agent
gets a 403. No signing key is needed when every server is bearer.

```bash
DAIMON_MCP_IDENTITY__SERVERS='[{"name": "tools", "url": "https://tools.example.com/mcp",
  "auth": "bearer", "requester_meta": true, "workspaces": ["discord:<guild id>"],
  "agents": ["<agent name>"]}]'
DAIMON_MCP_IDENTITY__BEARERS='{"tools": "<key>"}'
```

Daimon sends the key in place of the caller's own credential, which never
reaches the server. On every `tools/call` it first removes any
`params._meta.requester_platform_user_id`, `requester_conversation` and
`requester_kind` the caller supplied, then sets them from the live run. Those
keys are removed under `_meta` of every method, not only tool calls.

- `requester_platform_user_id`: the asker's user id (Discord only). For an
  unattended run, the person it runs for: a routine's owner, or whoever set up
  the watch, timer or wake.
- `requester_conversation`: `{"place_type": "channel" | "thread" | "dm",
  "channel_id": ..., "parent_channel_id": ...}`. `parent_channel_id` is a
  thread's channel and null otherwise. For a routine, its delivery place. A routine
  with no place (no destination, or a thread with no parent) is stamped with the
  asker and kind but no place, so a server that requires a place refuses every read
  from it (fails closed); writes are unaffected.
- `requester_kind`: `"person"` only while a person's own message or click is
  being answered. `"routine"` means any unattended run: a routine, watch,
  timer, continuation wake or DM routine. `"agent_chat"` is a turn a person
  started from an MCP client signed in to the hub.

`"agent_chat"` carries no `requester_conversation` or wake link. Daimon sends it
only to a server with `"agent_chat_requester": true`, off by default. Agent,
coding and CLI keys name nobody. So does a send while another turn still runs,
the turn after a send that failed with a server error or timed out, and an older
conversation's first turn (the last two logged as
`agent_chat.requester_withheld`). Turn the option on only once every process
runs this release: older ones send without clearing the record.

A DM that is not open yet is `{"place_type": "dm", "channel_id": null,
"parent_channel_id": null}`; a routine can only DM its owner.

A routine run is stamped only while its routine still exists, belongs to the
same organisation and agent, and still has the owner signed into its
credential when it started. A changed owner or agent means no stamp.
`requester_conversation` is left out for a legacy thread with no recorded
channel, or nowhere. A sender from another organisation, a replaced session and
two turns at once carry none of the three fields, so a server must not treat a
call with no `requester_kind` as a routine.

### Wake the conversation when a server's job ends

A `requester_meta` server that starts long work can list the tools that start it
in `"wake_tools"`. A call to one in a person's turn also carries
`params._meta.wake_url`, a private [callback watch](watches.md#callback-watches)
link; one the caller supplied is removed. Each `POST` of the outcome wakes the
conversation once, in a turn that reads and reports. Keep the link out of logs.

Each call gets its own link to one watch per conversation and server. The watch
follows the conversation to its newest session and lasts a day after the latest call.
It needs the `watches` feature and `DAIMON_WATCHES__CALLBACK_BASE_URL`. In a Discord
DM each post runs as a fresh private turn in that DM. A Slack DM, a helper or an owner
at the watch limit gets none.

Daimon returns 400 for non-JSON, duplicate keys, failed re-encoding or tool calls without object `params`.
It forwards GET and DELETE without a body. To rotate the key, change the secret and restart the MCP service.

For server-provided skills, see [Skills served by MCP servers](mcp-skills.md).

## Give an agent Google Workspace access

An agent can act as one Workspace user, with scopes you choose. Set
[`DAIMON_CREDENTIALS__GOOGLE_SA_JSON`](configuration.md#daimon_credentials__google_sa_json)
to a service-account key, and grant that account domain-wide delegation in
Google Workspace. Then bind the agent:

```bash
daimon agents bind-google <agent> <email> --scopes <scope>
```

Repeat `--scopes` for more scopes. The agent's `get_cli_token(service="gcloud")`
call then returns a token that impersonates only that user and those scopes.
An unbound agent gets an error naming the missing binding.
