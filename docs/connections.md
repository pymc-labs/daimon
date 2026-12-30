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
| **For everyone here** | It is connected and everyone in the team can use it at once. Only the team sees this button. In a public thread of one Space the button names the Space and shares with its people. In a Discord DM it names the server. |
| **Only for me** | It is connected for that person alone. |
| **Cancel** | Nothing is connected. |

If the server needs a key or a sign-in, the form or the link follows. A form for a shared key says when others will use the key too. The same press is [your yes](#use-connections-through-an-agent), and the agent goes on. Where people from outside read there is no card: ask in a private chat.

A server they can already use needs no card. A server someone else added for themselves alone gets its own card.

A signed-in coding tool adds one with `add_connection`, for the person alone, without a card, if the server answers.

<!-- knowledge: web -->
In the web app, open Integrations, then Connections, press **Add connection** and give a name and an address. If the server wants a key, the panel asks for it. A server that does not answer is not added.
<!-- /knowledge -->

In chat, a card asks the person before the agent changes, removes or shares a connection, or shares an agent.

People sign in to a server in one of these ways:

| Sign-in | What it means | Who adds it |
| --- | --- | --- |
| None | The server asks for nothing. | Anyone |
| Shared key | Everyone uses one key, saved with the connection. | Anyone |
| Each person signs in | Each person signs in with their own account on the server. | Anyone |
| Automatic | Daimon signs each call with the person who makes it. | An operator |

A server that anyone may add needs a public `https` address. Daimon asks for a shared key in a private form, never in the conversation, and shows it to nobody. Keys and sign-ins need the operator's [encryption keys](configuration.md#daimon_crypto__keys).

Only admins and the person who added a connection see its full address. Others see the host name.

An operator adds a [signed server](mcp-servers.md#let-a-server-verify-who-is-calling) with `connection` on its entry in [`DAIMON_MCP_IDENTITY__SERVERS`](configuration.md#daimon_mcp_identity__servers). It becomes a connection in each workspace the entry names when the MCP service restarts. A company data server always is one. Nobody can use it until an admin shares it, unless [agents had the server before](self-hosting.md#move-agents-servers-to-connections). Nobody is asked before their first use of it. Without its entry nobody reaches it, and its shares and levels stay. Nobody can add another connection with its name or address.

A company data server is shared only with Spaces, for their members. An agent reads it in a private chat, in public threads of a Space's rooms, also where its guests read, and in a routine or [workflow step](workflow-access.md#company-data-in-a-step) there. A workflow step with no place reads it as its publisher's private chat would. No card opens it elsewhere.

<!-- knowledge: web -->
The web app's chat has no company data.
<!-- /knowledge -->

A change shows the server's own card, or runs without one at Full access. A tool the operator marked `needs_a_person` or `file_edit` always asks. Routines, and rooms a guest reads, change nothing. A workflow step changes what publishing it approved, without a card. A coding tool changes data in one call: keep its question on.

Until a connection is shared, only the person who added it can use it.

## Share a connection

The person who added a connection, or an admin, shares it with named people, a Space (on Discord) or everyone. On Teams, use the person's full name or work email. A share applies at once, and nobody is messaged about it. Each person is asked once, [the first time they use it](#use-connections-through-an-agent).

Everyone means the team: not someone from another organisation, a web guest, a guest on Slack or Teams, or where admins name team roles in Discord, a member without one. Only an admin or someone on the team shares with everyone or a Space; a guest shares with named people. A share to a named person still reaches them; a later joiner needs their own share.

Taking a share back applies at once.

## Say what each tool may do

Each tool of a connection has one level, for agents and coding tools alike:

| Level | What happens |
| --- | --- |
| No access | Nobody can use the tool. |
| Ask first | An agent asks the person on a card before each use. A workflow step runs it if [publishing approved it](workflow-access.md#tools-a-step-may-use). A coding tool is told to ask the person. |
| Full access | The tool runs without a question. |

Whoever added a connection, or an admin, sets a level. Without one, a tool that reads has Full access and one that changes things has Ask first, by what its server says, else its name. A level belongs to the tool's name, so it stays when the server changes the tool. Where a [signed server](mcp-servers.md#let-a-server-verify-who-is-calling) lists different tools for each person, everyone sees only their own, an admin too. An admin's level for a tool still holds for everyone. A new or changed tool asks nobody: whoever trusts a server less gives its tools No access or Ask first.

An agent's or a channel's [tool rule](permissions.md) can only make a level stricter.

<!-- knowledge: web -->
In the web app, set levels in the connection's panel: Reads and Changes things, each with a level for the whole group.
<!-- /knowledge -->

A server's instructions, skills and knowledge come with the connection, and only to people who can use it.

## Pause or remove a connection

Pausing stops every use of a connection at once and keeps its shares, its levels and people's yeses. The person who added it, or an admin, pauses it and resumes it, an admin's pause too. A guest who added it resumes only their own pause.

Removing it also deletes its shares, levels, key and people's sign-ins.

## Use connections through an agent

An agent uses the connections of the person it works for, and no tool with No access. No agent keeps its address or key.

The agent works for whoever asks it, also when another agent hands the task on. A routine, a timer and a watch work for their owner, and a workflow for [whoever published it](workflows.md#who-a-workflow-runs-as). A person from outside has nobody's connections.

A person says yes once to each connection somebody else added, the first time an agent or a coding tool uses it for them. The card names the connection, who shared it and its server. Before the yes an agent knows only its name, an admin's too. The yes counts everywhere: for every agent, in every room, in coding tools and in routines, watches and workflows. It lasts until the person stops it, by telling an agent. The next use then asks again.

<!-- knowledge: web -->
In the web app, press **Stop** in the connection's panel.
<!-- /knowledge -->

Nobody is asked for a connection they added or signed in to with their own account. The person who added a connection, or an admin, can also approve it for everyone, by telling an agent. Where each person signs in themselves, the sign-in is the yes: a card asks them to sign in, and the press shows them their link, for them alone.

Who reads the room also counts:

| Who has the connection | Private chat | A public thread of one Space | Other rooms of the workspace |
| --- | --- | --- | --- |
| Everyone here | Works | Works | Works |
| That Space | Works | Works | Works if asked |
| You alone, named people or another Space | Works | Works if asked | Works if asked |

In a team-only room the agent also sees what only you have, and uses it only when you ask. Elsewhere it sees what works there.

A connection works in every channel, private chat and coding tool by default, with nothing opened. Where people from outside read, or where Daimon cannot check who reads, it works only if its **People from outside** switch is on. Then those who have it can use it there. People from outside use it with nobody's own account, and only if everyone here has it.

To use a connection only in some channels, keep it to them. It then works in those channels and their threads, and nowhere else in channels. Private chats and coding tools are no channels, so it works there as before. In a channel it is not kept to, where people from outside read, it answers as a name that does not exist. In a team channel, someone who has it may be told it works only in other channels. A connection kept to no channel works in none until you choose **Anywhere** again.

The person who added a connection, or an admin, sets both, by asking an agent in chat. A guest who added one cannot.

<!-- knowledge: web -->
In the web app, use **People from outside** and **Where it works** in the connection's panel.
<!-- /knowledge -->

A routine, a watch or a workflow has nobody there to ask. If its owner's yes to a connection is missing, Daimon asks the owner once, by private message, and that is the same yes. If the owner leaves, the task stops, and [picked admins](messages.md) are told. A watch on a connection is made only in its owner's own message.

In a thread several people share on OpenAI, Gemini or OpenRouter, and in a page's question to an agent, nobody's own account is used.

Before each message Daimon tells the agent which connections it can use there. While a tool runs, the chat shows its title and the connection's name. The agent can also [add a skill](mcp-skills.md) from a connection everyone has.

## Choose how an agent uses connections

The setting `agent_connections` says whether an agent may use the connections of the person it answers:

- **On** (default): the agent uses what that person can use.
- **Off**: the agent has no connection tools.

A tool set to Ask first shows a card before each use, with the tool, the connection and what is sent. On OpenAI and Gemini the card needs [approval cards](providers.md#what-daimon-adds-on-other-providers) on. A routine or a workflow runs a change set to Ask first only where the operator lists it in [`unattended_writes`](configuration.md#daimon_tool_safety__unattended_writes). A workflow also runs one that an admin granted it or its reviewer approved.

Whoever may change the agent sets it in the agent editor or in chat, an operator with `daimon features set agent_connections off --tier agent --agent NAME`.

## Share an agent

A person who may change an agent shares it with named people, a Space or everyone, for use from their coding tool, at once. Teams has no coding-tool sign-in and no shared agents.

## Use connections from a coding tool

Add Daimon to a coding tool once, with the hub's login address for your chat app, `<origin>/discord/mcp` or `<origin>/slack/mcp`, then sign in with that app. In Claude Code:

```bash
claude mcp add --transport http daimon "https://mcp.example.com/discord/mcp"
```

<!-- knowledge: web -->
In the web app, **Use from a coding tool** on the Connections tab shows the address and the Claude Code command to copy.
<!-- /knowledge -->

It then calls `what_can_i_use` to see the connections it reaches, workspace by workspace. One that waits for your yes is listed by name only: `use_my_connections` gives the yes, and the coding tool asks you before that call. With a Discord sign-in it reads company data too, and [changes it](plugin.md#confirm-changes-and-edit-google-files).

`find_tools` searches their tools. `use_tool` runs a tool that only reads. `make_change` runs any other, so the coding tool can ask the person before a change. Each tool is also listed as `<connection>__<tool>` at 40 tools or fewer. `read_skill` and `read_knowledge` read a connection's skills and knowledge. Every use passes the same checks as in chat.

## Sign in to a connection

Where each person signs in, the first use from a coding tool answers with a sign-in link, for that person alone, for ten minutes.

In chat, a person asks Daimon to sign them in or out, on a button only they can use.

<!-- knowledge: web -->
The web app's chat shows no card. Daimon gives a link that opens the request on the Connections tab, and the chat goes on after it.
<!-- /knowledge -->

## See who used what

Daimon records each use of a connection: the person, the agent that used it for them, the connection and tool, the time, and whether it ran. A use by an agent shows as the agent for the person, or the agent alone where nobody asked. It never records what was sent or came back. Admins read the record in chat, and the person who added a connection reads its record. A use of a signed server's tool that the reader does not have shows as "tool not shown".

<!-- knowledge: web -->
In the web app, each connection shows its latest calls.
<!-- /knowledge -->

Daimon deletes these records after
[`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](configuration.md#daimon_retention__security_audit_days)
(90 days).

## When a person leaves

Daimon deletes the shares made to them and their yeses, as when they erase their data. The connections they added stay with the workspace.
