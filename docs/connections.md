# Connections

A connection is an outside server that people in a workspace reach through Daimon, with tools, skills and knowledge. People use it from their coding tool or through an agent in chat.

## Turn Connections off

Connections is on by default. An admin turns it off for the workspace, or an operator for the deployment:

```bash
daimon features set connections off --tier workspace
```

While it is off, nobody is offered a connection, and agents lose the servers that [became connections](self-hosting.md#move-agents-servers-to-connections). Company data closes too, and an agent asked for it says so.

## Add a connection

Anyone in the workspace can add a connection. Give an agent in chat its address and what you want.

Daimon asks the server how people sign in, then posts one card with the server's name and address, and in a channel who can read the answers. Only the person who asked can press it:

| Button | What happens |
| --- | --- |
| **For everyone here** | An admin's press shares it at once and approves the tools the card names. Where a key or sign-in comes first, the tools wait as one request to that admin. Anyone else's connects it for them and asks the admins to share it. In a public thread of one Space the button names the Space and shares with its people. |
| **Only for me** | It is connected for that person, and nobody else is asked. |
| **Cancel** | Nothing is connected. |

If the server needs a key or a sign-in, the form or the link follows. The same press is [your yes](#use-connections-through-an-agent), and the agent goes on. Where people from outside read there is no card: ask in a private chat.

A server they can already use needs no card. A server someone else added for themselves alone gets a card of its own.

A coding tool adds a connection for the person alone, without a card, if the server answers.

<!-- knowledge: web -->
In the web app, open Integrations, then Connections, press **Add connection** and give a name and an address. If the server wants a key, the panel that opens asks for it. A server that does not answer is not added.
<!-- /knowledge -->

In chat, a card asks the person before the agent changes, removes, shares or reviews a connection, decides requests, or shares an agent.

People sign in to a server in one of these ways:

| Sign-in | What it means | Who adds it |
| --- | --- | --- |
| None | The server asks for nothing. | Anyone |
| Shared key | Everyone uses one key, saved with the connection. | Anyone |
| Each person signs in | Each person signs in with their own account on the server. | Anyone |
| Automatic | Daimon signs each call with the person who makes it. | An operator |

A server that anyone may add needs a public `https` address. Daimon asks for a shared key in a private form, never in the conversation, and shows it to nobody. Keys and sign-ins need the operator's [encryption keys](configuration.md#daimon_crypto__keys).

Only admins and the person who added a connection see its full address. Others see the host name.

An operator adds a [signed server](mcp-servers.md#let-a-server-verify-who-is-calling) with `connection` on its entry in [`DAIMON_MCP_IDENTITY__SERVERS`](configuration.md#daimon_mcp_identity__servers). It becomes a connection in each workspace the entry names when the MCP service restarts. A company data server always is one. Nobody can use it until admins review its tools and share it, unless [agents had the server before](self-hosting.md#move-agents-servers-to-connections). Without its entry nobody reaches it, and its shares and reviews stay. Nobody can add another connection with its name or address.

A company data server is shared only with Spaces, for their members. An agent reads it in a private chat, in public threads of a Space's rooms, also where the Space's guests read, and in a routine that posts or a [workflow step](workflows-advanced.md#company-data-in-a-step) that works there. No card opens it elsewhere.

<!-- knowledge: web -->
The web app's chat has no company data.
<!-- /knowledge -->

A change shows the server's own card, or runs without one at Full access. A tool the operator marked `needs_a_person` or `file_edit` always asks. Routines, and rooms a guest reads, change nothing. A workflow step changes only what its scope allows, without a card. A coding tool changes data in one call: keep its question on.

Until a connection is shared, only the person who added it can use it.

## Share a connection

The person who added a connection, or an admin, shares it with named people, a Space (on Discord) or everyone. On Teams, use the person's full name or work email. An admin approves each share, and their own applies at once.

Everyone means the team: not someone from another organisation, a web guest, a guest on Slack or Teams, or where admins name team roles in Discord, a member without one. A share to a named person still reaches them; a later joiner needs their own share.

A member's share waits as a request. Daimon sends up to three admins a card by private message, and the member and the people a share names hear the decision the same way.

<!-- knowledge: web -->
In the web app, admins also decide requests on the Connections tab.
<!-- /knowledge -->

Taking a share back applies at once.

## Say what each tool may do

Each tool of a connection has one level, for agents and coding tools alike:

| Level | What happens |
| --- | --- |
| No access | Nobody can use the tool. |
| Ask first | An agent asks the person on a card before each use. A coding tool is told to ask the person. |
| Full access | The tool runs without a question. |

Only an admin sets a level. The person who added a connection uses its tools meanwhile, until an admin reviews them. A tool that reads starts with Full access, one that changes things with Ask first, by what its server says, else its name.

A tool whose text changes waits again, with its old level proposed, or a stricter one if a read became a change. No access holds for every wording. The first approved share approves the tools its card names, with the levels it shows. A later share approves none.

An agent's or a channel's [tool rule](permissions.md) can only make a level stricter.

<!-- knowledge: web -->
In the web app, an admin sets levels in the connection's panel: waiting tools first, with one **Approve**, then Reads and Changes things, each with a level for the whole group.
<!-- /knowledge -->

## Review instructions and skills

A server's instructions, its notes on using its tools, wait like a tool. Once approved, the coding tool reads them in `what_can_i_use`.

Skills follow the connection's skills setting. With Wait for review, each skill waits for an admin, and a skill that changes waits again. With Flow freely, people get skills as the server lists them. Approve on a chat card leaves Wait for review; an admin can change it after. Knowledge is not reviewed.

## Pause or remove a connection

Pausing stops every use of a connection at once and keeps its shares and reviews. The person who added it, or an admin, pauses it. An admin resumes it, or that person while it is not shared.

Removing it also deletes its shares, reviews, key and people's sign-ins.

## Use connections through an agent

An agent uses the connections of the person it works for, and only the tools an admin allowed. It can use every tool of one you alone have. No agent keeps its address or key.

The agent works for whoever asks it, also when another agent hands the task on. A routine, a timer, a watch and a workflow work for their owner. A person from outside has nobody's connections.

The agent asks the person first, on a card that names one connection. A yes in a private chat counts in all their private chats with that agent. It ends when they tell the agent to stop, or when somebody else who is no admin changes the agent. A changed skill from a repository or a skills server ends it too, as nobody can say who changed it. Elsewhere it counts in that conversation for 24 hours.

<!-- knowledge: web -->
In the web app, press **Stop** in the connection's panel.
<!-- /knowledge -->

The agent does not ask for a shared connection that uses nobody's own account, where only admins can change the agent or all its owners have the connection too.

Who reads the room also counts:

| Who has the connection | Private chat | A public thread of one Space | Other rooms of the workspace |
| --- | --- | --- | --- |
| Everyone here | Works | Works | Works |
| That Space | Works | Works | Works after your yes |
| You alone, named people or another Space | Works | Works after your yes | Works after your yes |

In a room the agent lists only what works there, and never a connection others there do not have: name it to use it.

Where people from outside read, or where Daimon cannot check who reads, a connection works only if everyone here has it and an admin opened it. An admin opens it by asking an agent in chat. Anyone there can then use it, with nobody's own account.

<!-- knowledge: web -->
In the web app, an admin uses **People from outside** in the connection's panel, once everyone here has it.
<!-- /knowledge -->

A routine, a watch or a workflow has nobody there to ask. It asks its owner once, privately, for each connection of theirs it needs. That yes lasts until the owner stops it, in chat or on the task's page, and a change to the task asks again. A watch on a connection is made only in its owner's own message, a workflow gets its yes when published, and a timer you set keeps your answer. If the owner loses the connection or leaves, the task stops using it, and the owner or the admins are told once.

<!-- knowledge: web -->
A routine's or a workflow's page lists what it uses, with **Stop**. The owner's own change on the web keeps the yes.
<!-- /knowledge -->

In a thread several people share on OpenAI, Gemini or OpenRouter, and in a page's question to an agent, nobody's own account is used.

Before each message Daimon tells the agent which connections it can use there. While a connection's tool runs, the chat shows the connection's name and the tool's title. The agent can also [add a skill](mcp-skills.md) from a connection everyone has.

## Choose how an agent uses connections

The setting `agent_connections` says whether an agent may use the connections of the person it answers:

- **Ask first** (default): the agent asks that person as above.
- **Blocked**: the agent has no connection tools. Blocking also ends the answers people gave.
- **On**: the agent does not ask in a person's own private chat with it. In a room it still asks for a connection not everyone there has. Only a server admin sets it. It counts while the agent has no owner, or its owner and co-owners are all admins; otherwise the agent asks first. Daimon admins, and people who can push to a repository it reads, can still influence such an agent.

<!-- knowledge: web -->
In the web app, a server admin sets On the same way, and an owner who is an admin of the web app counts as an admin.
<!-- /knowledge -->

A tool set to Ask first shows a card before each use, with the tool, the connection and what is sent. On OpenAI and Gemini the card needs [approval cards](providers.md#what-daimon-adds-on-other-providers) on. A routine or a workflow runs a change set to Ask first only where the operator lists it in [`unattended_writes`](configuration.md#daimon_tool_safety__unattended_writes). A workflow also runs one that an admin granted it or its reviewer approved.

An admin or the agent's owner chooses Ask first or Blocked, an operator with `daimon features set agent_connections ask --tier agent --agent NAME`.

## Share an agent

A person who may change an agent shares it with named people, a Space or everyone, for use from their coding tool. An admin approves each share. Teams has no coding-tool sign-in and no shared agents.

## Use connections from a coding tool

Add Daimon to a coding tool once, with the hub's login address for your chat app, `<origin>/discord/mcp` or `<origin>/slack/mcp`, then sign in with that app. In Claude Code:

```bash
claude mcp add --transport http daimon "https://mcp.example.com/discord/mcp"
```

<!-- knowledge: web -->
In the web app, **Use from a coding tool** on the Connections tab shows the address and the Claude Code command to copy.
<!-- /knowledge -->

It then calls `what_can_i_use` to see the connections it reaches, workspace by workspace. With a Discord sign-in it reads company data too, and [changes it](plugin.md#confirm-changes-and-edit-google-files).

`find_tools` searches their tools. `use_tool` runs a tool that only reads. `make_change` runs any other, so the coding tool can ask the person before a change. Each tool is also listed as `<connection>__<tool>` at 40 tools or fewer. `read_skill` and `read_knowledge` read a connection's skills and knowledge. Every use passes the same checks as in chat.

## Sign in to a connection

Where each person signs in, the first use from a coding tool answers with a sign-in link, for that person alone, for ten minutes.

In chat, a person asks Daimon to sign them in or out, on a button only they can use.

<!-- knowledge: web -->
The web app's chat shows no card. Daimon gives a link that opens the request on the Connections tab, and the chat goes on after it.
<!-- /knowledge -->

## See who used what

Daimon records each use of a connection: the person, the agent that used it for them, the connection and tool, the time, and whether it ran. A use by an agent shows as the agent for the person, or the agent alone where nobody asked. It never records what was sent or what came back. Admins read the record in chat.

<!-- knowledge: web -->
In the web app, each connection shows its latest calls.
<!-- /knowledge -->

Daimon deletes these records after
[`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](configuration.md#daimon_retention__security_audit_days)
(90 days).

## When a person leaves

Daimon deletes the shares made to them, their yeses and their open requests, as when they erase their data. The connections they added stay with the workspace. When an agent's owner erases their data, an agent set to On goes back to Ask first.
