# Connections

A connection is an outside server that people in a workspace reach through Daimon. It carries tools, skills and knowledge. People use it from their coding tool or through an agent in chat, which reaches what the person it works for reaches. Admins decide who reaches each connection and what it may do.

## Turn Connections on

Connections is off by default. A workspace admin turns it on for the workspace, or an operator for the whole deployment:

```bash
daimon features set connections on --tier workspace
```

While it is off, Daimon offers nobody a connection or a connection tool.

## Add a connection

Anyone in the workspace can add a connection. Ask an agent in chat, with the server's address and what you want done.

Daimon asks the server how people sign in, then posts one card. The card shows the server's name and address, and in a channel who can read the answers. Only the person who asked can press it, and they pick who the connection is for:

| Button | What happens |
| --- | --- |
| **For everyone here** | An admin's press shares it at once and approves the tools the card names. Anyone else's connects it for them and asks the admins to share it. In a public thread of one Space the button names the Space and shares with its people. |
| **Only for me** | It is connected for that person, and nobody else is asked. |
| **Cancel** | Nothing is connected. |

If the server needs a key or a sign-in, the form or the link follows the press. The same press lets the agent use the connection in that conversation until tomorrow, and the agent goes on with the work by itself. Where people from outside read, there is no card: the agent says to ask it in a private chat.

A server they can already use needs no card. If someone already added the address, Daimon tells those who have the connection, and asks for a sign-in or a key where one is missing. Everyone else learns only that an admin can share it.

A coding tool adds a connection for the person alone, without a card.

<!-- knowledge: web -->
In the web app, open Integrations, then Connections, press **Add connection** and choose the sign-in.
<!-- /knowledge -->

In chat, a card asks the person before the agent manages connections: before it changes, removes, shares or reviews one, decides requests, or shares an agent. The card says all that Approve sets off, such as the tools a first share approves. One press covers one request, with everything it names. Taking a share back asks nothing. If the connection was replaced after the card was shown, nothing is done.

People sign in to a server in one of these ways:

| Sign-in | What it means | Who adds it |
| --- | --- | --- |
| None | The server asks for nothing. | Anyone |
| Shared key | Everyone uses one key, saved with the connection. | Anyone |
| Each person signs in | Each person signs in with their own account on the server. | Anyone |
| Signed by Daimon | Daimon signs each call with the person who makes it. | An operator |

A server that anyone may add needs a public `https` address. Daimon asks for a shared key in a private form, never in the conversation. It shows the saved key to nobody. While the operator has set no [encryption keys](configuration.md#daimon_crypto__keys), Daimon can keep no key or sign-in, so connections with a shared key or a sign-in for each person are refused.

Daimon shows a connection's full address only to the person who added it and to admins. Everyone else sees the server's host name.

An operator adds a [signed server](mcp-servers.md#let-a-server-verify-who-is-calling) with `connection` on its entry in [`DAIMON_MCP_IDENTITY__SERVERS`](configuration.md#daimon_mcp_identity__servers). It becomes a connection in each workspace the entry names, at the next start of the MCP service. A company data server always is one. Admins review its tools and share it: until then nobody can use it, unless [agents had the server before](self-hosting.md#move-agents-servers-to-connections). Without its entry nobody reaches it, and its shares and reviews stay for when the entry returns. Nobody can add another connection with such a server's name or address.

A company data server is shared only with Spaces. It cannot be used as a connection yet: people reach company data through the agents it is set up for.

A call from a coding tool signs the person as `sub`, their workspace as `ws`, an all-zero `agent` and no place.

Until a connection is shared, only the person who added it can use it. That is how they try it out.

## Share a connection

The person who added a connection, or an admin, shares it with named people, a Space or everyone. On Teams, name a person as Teams shows them, or by work email address. Spaces exist where the chat app has them, as in Discord. An admin approves each share, and an admin's own share applies at once.

Everyone means the team: not someone from another organisation, a web guest, a guest on Slack or Teams, or where admins name team roles in Discord, a member without one. A share to a named person still reaches them.

A member's share waits as a request. Daimon sends up to three admins a card by private message, to approve or decline. Daimon tells the member the decision by private message. A person a share names gets a private message that says where to use it.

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

Only an admin sets a level, higher or lower. A tool waits until an admin does, and nobody can use it before. A tool that reads starts with Full access, one that changes things with Ask first. Daimon goes by what the server says, else by the tool's name.

A tool whose text changes waits again, with its old level proposed. So does one that turns from a read into a change, with the stricter level. No access holds for every wording. The first approved share approves the tools its card names, with the levels it shows. A later share approves none.

An agent's or a channel's [tool rule](permissions.md) can only make a level stricter.

<!-- knowledge: web -->
In the web app, an admin sets levels in the connection's panel: waiting tools first, with one **Approve**, then Reads and Changes things, each with a level for the whole group.
<!-- /knowledge -->

## Review instructions and skills

A server's instructions, its notes on using its tools, wait like a tool. Once approved, the coding tool reads them in `what_can_i_use`.

Skills follow the connection's skills setting. With Wait for review, each skill waits for an admin, and a skill that changes waits again. With Flow freely, people get skills as the server lists them. An admin picks the setting when approving a connection's first share, and can change it after. Knowledge is not reviewed.

## Pause or remove a connection

Pausing stops every use of a connection at once and keeps its shares and reviews. The person who added it, or an admin, pauses it. An admin resumes it; the person who added it can while it is not shared.

Removing a connection deletes it with its shares, reviews, saved key and people's sign-ins.

## Use connections through an agent

An agent uses the connections of the person it works for, and only the tools an admin allowed. While a connection is yours alone, the agent can use all its tools for you. No agent is given a connection, and none keeps its address or key.

The agent works for whoever asks it, also when another agent hands the task on. A routine, a timer, a watch and a workflow work for their owner. A person from outside has nobody's connections.

The agent asks the person first, on a card that names one connection. A yes covers that connection, for that person, in that conversation, for 24 hours. It does not ask for a shared connection that uses nobody's own account, where only admins can change the agent or all its owners have the connection too.

Who reads the room also counts:

| Who has the connection | Private chat | A public thread of one Space | Other rooms of the workspace |
| --- | --- | --- | --- |
| Everyone here | Works | Works | Works |
| That Space | Works | Works | Works after your yes |
| You alone, named people or another Space | Works | Works after your yes | Works after your yes |

In a room the agent never says that you have a connection others there do not. Name it, or ask in a private chat, to use one.

Where people from outside read, or where Daimon cannot check who reads, a connection works only if everyone here has it and an admin opened it. An admin asks an agent in chat to let a connection work in rooms that people from outside read. Anyone there can then use it. Such a room uses nobody's own account.

<!-- knowledge: web -->
In the web app, an admin uses **People from outside** in the connection's panel, once everyone here has it.
<!-- /knowledge -->

A routine, a watch or a workflow has nobody there to ask. It asks its owner once, privately, for each connection of theirs it needs. That yes lasts until the owner stops it, in chat or on the task's page, and a change to the task asks again. A watch is made on a connection only in its owner's own message, a workflow gets its yes when published, and a timer you set yourself keeps your answer. If the owner loses the connection or leaves, the task stops using it and the owner, or the admins, are told once.

<!-- knowledge: web -->
A routine's or a workflow's page lists what it uses, with **Stop**. The owner's own change on the web keeps the yes.
<!-- /knowledge -->

In a thread several people share on OpenAI, Gemini or OpenRouter, and in a page's question to an agent, nobody's own account is used.

Before each message Daimon tells the agent which connections it can use there. The short context Daimon asks a server for before a message follows the same rules. Pausing a connection, or a tool that waits for review, stops every use until an admin acts. While a connection's tool runs, the chat shows the connection's name and the tool. The agent can also [add a skill](mcp-skills.md) from a shared connection.

## Choose how an agent uses connections

The setting `agent_connections` says whether an agent may use the connections of the person it answers:

- **Ask first** (default): the agent asks that person as above.
- **Blocked**: the agent has no connection tools. Blocking also ends the answers people gave.
- **On**: the agent does not ask in a person's own private chat with it. In a room it still asks for a connection not everyone there has. Only a server admin sets it. It counts while the agent has no owner, or its owner and co-owners are all admins; otherwise the agent asks first. Daimon admins can still change such an agent. People who can push to a repository the agent reads can still influence it.

<!-- knowledge: web -->
In the web app, a server admin sets On the same way, and an owner who is an admin of the web app counts as an admin.
<!-- /knowledge -->

Whatever this setting says, a tool set to Ask first shows the person a card before each use. The card names the tool and the connection and shows what will be sent. On OpenAI and Gemini the card needs [approval cards](providers.md#what-daimon-adds-on-other-providers) on. A routine or a workflow has nobody to ask. It runs a change set to Ask first only where the operator lists it in [`unattended_writes`](configuration.md#daimon_tool_safety__unattended_writes). A workflow also runs one that an admin granted it or its reviewer approved.

In a room, the agent lists only the connections that work there.

Company data an operator set up for the agent is already in its conversation as tools of their own.

An admin or the agent's owner chooses Ask first or Blocked. An operator sets it with `daimon features set agent_connections ask --tier agent --agent NAME`.

## Share an agent

A person who may change an agent shares it with named people, a Space or everyone. An admin approves each share. Each person it is shared with reaches the agent from their coding tool.

## Use connections from a coding tool

Add Daimon to a coding tool once, with the address of the hub's login for your chat app, `<origin>/discord/mcp` or `<origin>/slack/mcp`, then sign in with that app. For example, in Claude Code:

```bash
claude mcp add --transport http daimon "https://mcp.example.com/discord/mcp"
```

<!-- knowledge: web -->
In the web app, the **Use from a coding tool** button on the Connections tab shows the address and the Claude Code command, each with a copy button.
<!-- /knowledge -->

The coding tool then calls `what_can_i_use` to see the connections it reaches, workspace by workspace. For company data, ask an agent from the coding tool. [The hub](plugin.md) page says how.

`find_tools` searches their tools. `use_tool` runs a tool that only reads. `make_change` runs any other, so the coding tool can ask the person before a change. Each tool is also listed as `<connection>__<tool>` at 40 tools or fewer. `read_skill` and `read_knowledge` read a connection's skills and knowledge. Every use passes the same checks as in chat. [The hub](plugin.md) page covers the login.

## Sign in to a connection

Some connections ask each person to sign in with their own account. The first use from a coding tool answers with a sign-in link. The link works for that person alone, for ten minutes.

In chat, a person asks Daimon to sign them in or out. Daimon posts a button that only they can use.

<!-- knowledge: web -->
The web app's chat shows no card. Daimon gives a link that opens the request on the Connections tab, and the chat goes on after it.
<!-- /knowledge -->

## See who used what

Daimon records each use of a connection: the person, the agent that used it for them, the connection and tool, the time, and whether it ran. A use by an agent shows as the agent for the person, or the agent alone where nobody asked. An agent that is gone shows as Deleted agent. It never records what was sent or what came back. Admins read the record in chat.

<!-- knowledge: web -->
In the web app, each connection shows its latest calls.
<!-- /knowledge -->

Daimon deletes these records after
[`DAIMON_RETENTION__SECURITY_AUDIT_DAYS`](configuration.md#daimon_retention__security_audit_days)
(90 days).

## When a person leaves

Daimon deletes the shares made to them and their open requests, as it does when they erase their data. The connections they added stay with the workspace. When an agent's owner erases their data, an agent set to On goes back to Ask first.
