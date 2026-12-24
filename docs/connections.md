# Connections

A connection is an outside server that people in a workspace reach through Daimon. It carries tools, skills and knowledge. People use it from their coding tool or through an agent in chat, and an agent can be given it. Admins decide who reaches each connection and what it may do.

## Turn Connections on

Connections is off by default. A workspace admin turns it on for the workspace, or an operator for the whole deployment:

```bash
daimon features set connections on --tier workspace
```

While it is off, Daimon offers nobody a connection or a connection tool.

## Add a connection

Anyone in the workspace can add a connection. Ask an agent in chat, with the server's address and what you want done.

Daimon asks the server how people sign in, then posts one card. The card shows the server's name and address, the agent that gets it, who can use it, and the tools when the server lists them without a sign-in. Only the person who asked can press it. The press adds the connection, gives it to the agent, and opens the key form or the sign-in page if the server needs one. The agent then goes on with the work by itself.

Whoever connected it can use every tool at once when they ask the agent. For everyone else, an admin approves the tools on one card. A member who may not change the agent also needs an admin before a shared agent gets the connection. The agent goes on when the admin approves.

If someone already added the address, the card offers that connection to those who may use it. Everyone else learns only that an admin can share it.

A coding tool adds a connection for the person alone, without a card.

<!-- knowledge: web -->
In the web app, open Integrations, then Connections, press **Add connection** and choose the sign-in. Only there can an admin add a server that Daimon signs calls to.
<!-- /knowledge -->

In chat, a card asks the person before the agent manages connections: before it changes, removes, shares, reviews or gives one, decides requests, or shares an agent. The card says all that Approve sets off, such as the tools a first share approves. One press covers one request, with everything it names. Taking a share or an agent's connection back asks nothing. If the connection was replaced after the card was shown, nothing is done.

People sign in to a server in one of these ways:

| Sign-in | What it means | Who adds it |
| --- | --- | --- |
| None | The server asks for nothing. | Anyone |
| Shared key | Everyone uses one key, saved with the connection. | Anyone |
| Each person signs in | Each person signs in with their own account on the server. | Anyone |
| Signed by Daimon | Daimon signs each call with the person who makes it. | An admin |

A server that anyone may add needs a public `https` address. Daimon asks for a shared key in a private form, never in the conversation. It shows the saved key to nobody. While the operator has set no [encryption keys](configuration.md#daimon_crypto__keys), Daimon can keep no key or sign-in, so connections with a shared key or a sign-in for each person are refused.

Daimon shows a connection's full address only to the person who added it and to admins. Everyone else sees the server's host name.

An admin picks a signed server from those an operator opened to people's coding tools. An operator opens one with `direct_calls` in [`DAIMON_MCP_IDENTITY__SERVERS`](configuration.md#daimon_mcp_identity__servers). Set `workspaces` on the entry too: without it, an admin of any workspace can add the server. [Let a server verify who is calling](mcp-servers.md#let-a-server-verify-who-is-calling) explains signed servers.

A call from a coding tool signs the person as `sub`, their workspace as `ws`, an all-zero `agent` and no place.

Until a connection is shared, only the person who added it can use it. That is how they try it out.

## Share a connection

The person who added a connection, or an admin, shares it with named people, a Space or everyone. Spaces exist where the chat app has them, as in Discord. An admin approves each share, and an admin's own share applies at once.

Everyone means the team: not a person from another organisation, a web guest, a guest of your Slack workspace, or where admins name team roles in Discord, a member without one. A Slack member Daimon has not yet seen in your workspace's member list is left out until it has. A share to a named person still reaches them.

A member's share waits as a request. Daimon sends up to three admins a card by private message, to approve or decline. Daimon tells the member the decision by private message. A person a share names gets a private message that says where to use it.

<!-- knowledge: web -->
In the web app, admins also decide requests on the Connections tab.
<!-- /knowledge -->

Taking a share back applies at once.

## Decide what a connection may change

Each connection has one changes setting. It starts at Reads only, or at Changes ask first when an agent added it.

| Setting | What it allows |
| --- | --- |
| Reads only | Tools reviewed as reads. Daimon refuses a tool that changes something. |
| Changes ask first | Every reviewed tool. Daimon tells the coding tool to get the person's OK before a change. |
| Changes allowed | Every reviewed tool, with no extra step. |

A looser setting needs an admin, and a member's request for one waits like a share. A tighter setting applies at once.

## Review tools and skills

Daimon hides each tool a server lists until an admin reviews it as a read or a change, or turns it off. A server may word a tool differently for each person: each wording is reviewed once, a new or changed one waits, and approved ones stay offered. A tool turned off stays off in every wording. The first approved share approves the tools its card names, each as the kind its server suggests. A later share approves none.

A server's instructions, its notes on using its tools, are reviewed like a tool. Once approved, the coding tool reads them in `what_can_i_use`.

Skills follow the connection's skills setting. With Wait for review, each skill waits for an admin, and a skill that changes waits again. With Flow freely, people get skills as the server lists them. An admin picks the setting when approving a connection's first share, and can change it after. Knowledge is not reviewed.

## Pause or remove a connection

Pausing stops every use of a connection at once and keeps its shares and reviews. The person who added it, or an admin, pauses it. An admin resumes it; the person who added it can while it is not shared.

Removing a connection deletes it with the agents it was given to, its shares, reviews, saved key and people's sign-ins.

## Give a connection to an agent

The person who added a connection, or an admin, gives it to an agent they may change. In chat, someone who may not change the agent asks an admin instead: approving gives the connection and approves the tools the request names. An admin can also give connections to the built-in agent. An agent without Daimon's tools cannot be given one. Giving saves one record: the agent keeps no copy of the connection's address or key.

The agent uses the tools an admin approved. Whoever gave the connection can also try the tools that wait, when they ask the agent themselves.

Where each person signs in, the agent uses the sign-in of the person it answers, once they signed in from the agent's card. A routine or a timer uses its owner's. A task from another agent uses nobody's.

Before each message Daimon tells the agent which connections it was given. The agent's workflows and watches can use them too, and so can the short context Daimon asks a server for before a message. Pausing a connection, or a tool that waits for review, stops each of these until an admin acts. While a connection's tool runs, the chat shows the connection's name and the tool. The agent can also [add a skill](mcp-skills.md) from a connection it was given.

Anyone who may change the agent takes a connection from it in chat. Archiving an agent takes its connections from it. An agent moved to OpenAI or Gemini keeps its connections, and an agent on the [self-hosted harness](self-hosted-harness.md) can be given one.

<!-- knowledge: web -->
In the web app, give and take are under Agents in the connection's panel.
<!-- /knowledge -->

## Choose how an agent uses connections

The setting `agent_connections` says whether an agent may use the connections of the person it answers:

- **Ask first** (default): the agent asks that person once in each conversation. The answer lasts 24 hours.
- **Blocked**: the agent has no connection tools. Blocking also ends the answers people gave.
- **On**: the agent does not ask. Only a server admin sets it. It counts while the agent has no owner, or its owner and co-owners are all admins; otherwise the agent asks first. Daimon admins can still change such an agent. People who can push to a repository the agent reads can still influence it.

<!-- knowledge: web -->
In the web app, a server admin sets On the same way, and an owner who is an admin of the web app counts as an admin.
<!-- /knowledge -->

In a conversation the agent looks things up with the access of the person it answers. A task another agent hands over asks that person first, also with On. Each change asks that person on a card that names the tool and the connection and shows what will be sent, whatever this setting says. On OpenAI and Gemini this needs [approval cards](providers.md#what-daimon-adds-on-other-providers) on.

In a room, the agent uses, lists and names only connections that everyone there has. Connections for one person work in a private chat with it. What the agent was given works in every room. Where people from outside read, it works only once an admin asks for that when giving the connection. With the person's own sign-in, it also waits where Daimon cannot check who reads. A page's question to an agent uses nobody's connections. A routine uses only connections given to the agent, and [tool safety](permissions.md) decides what it may change.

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

`find_tools` searches their tools. `use_tool` runs a tool an admin reviewed as a read, or one the server marks as a read while only you reach the connection. `make_change` runs any other, so the coding tool can ask the person before a change. Each tool is also listed as `<connection>__<tool>` at 40 tools or fewer. `read_skill` and `read_knowledge` read a connection's skills and knowledge. Every use passes the same checks as in chat. [The hub](plugin.md) page covers the login.

## Sign in to a connection

Some connections ask each person to sign in with their own account. The first use from a coding tool answers with a sign-in link. The link works for that person alone, for ten minutes.

In chat, a person asks Daimon to sign them in or out. Daimon posts a button that only they can use.

<!-- knowledge: web -->
In the web app's chat there is no card. Daimon gives a link that opens the request on the Connections tab. The person finishes it there, and the chat goes on.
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
