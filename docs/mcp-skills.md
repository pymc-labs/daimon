# Skills served by MCP servers

## Add a skill a server serves

A server that implements the MCP Skills extension (`io.modelcontextprotocol/skills`,
protocol revision 2026-07-28) can serve skills. Ask the agent to add one by
server and skill name, or by its `skill://` URI. It goes through the same
preview and approval as any added skill, and becomes the agent's own.

Daimon checks every file against the size and SHA-256 the server lists, and
refuses a skill that fails or whose files are built per request. Adding it
again publishes a new version only when its content changed.

A server with a shared token is asked with it. A relay server is asked with a
signed token naming the person asking and the channel. A server that signs
each person in separately cannot serve skills to Daimon.

From a [connection](connections.md#use-connections-through-an-agent) everyone here has,
ask the agent that should get the skill. It can add only skills an admin approved on the
connection, and none from a connection where each person signs in.

<!-- knowledge: web -->
### Follow a server's skills in the web app

The agent editor's **Add skill** list offers the skills of the web app's
[data server](web.md#connect-agents-to-a-data-server). An added skill joins the
library read-only and follows the server.

Daimon checks the server every 15 minutes, or on **Check now** in the library.
A new version moves every agent that follows the skill. An agent that pins it
shows **Update available** instead; following again moves it at once. A skill
the server stops offering keeps its last version. **Fork** makes an editable
copy, under a name you choose, that does not follow. Agents fixed by the
server's settings show **Managed by settings** and never move.

An update that adds or changes a script, or changes `allowed-tools`, waits
until an admin approves it. Other changes, such as `.md` and `.txt` files,
apply without approval.

An agent switched to OpenAI or Gemini follows updates too, from Daimon's own
library. OpenAI uploads each version of a custom or channel skill, and a skill
over its size limit is off there. Gemini carries the default skills only.
Self-hosted agents follow too, from Daimon's own library.
<!-- /knowledge -->

## Skills changed from chat ask first

An agent that imports skills from GitHub, edits a skill's files or refreshes its
repo skills first shows a preview. It names the repository, branch and folder,
the skills it adds, the library skills it replaces and the agent that gets them.

You approve that same preview on a confirmation card. If the repository changed
after the preview, nothing is imported and the agent must preview again.

A routine, a scheduled run or an agent key is refused. The web app, the
`daimon` command line and Daimon's own sync of a repository an admin connected
work as before. With approval cards turned off, these tools do nothing from chat.
