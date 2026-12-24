- **Connections: share an outside server with a team (Discord, off by default).**
  A connection is an outside server that carries tools, skills and knowledge. Anyone
  adds one in chat or on the web app's Integrations page and tries it alone. In chat,
  Daimon finds out how people sign in, and one card asks who it is for: everyone there, or
  only them. It says who can read the answers and takes the key or the sign-in. That press also
  lets the agent use the connection in that conversation for a day, so it goes on with the work
  that waited. In the web app's chat a link opens the same
  request. An admin approves
  each share with named people, a Space or everyone (the team: not a person from another
  organisation, a web guest or a Slack guest), on a card in chat or in the web
  app, and the first one approves the tools its card names. People add Daimon to their
  coding tool once, with one address shown in chat and on the Connections tab, and use
  every connection they reach there. Each connection has a sign-in kind, and tools and skills that wait for an admin.
  Each tool has a level only an admin sets: no access, ask first or full access. An agent can be shared the same way. It is never given a
  connection: it reaches what the person it works for reaches, also in their workflows, watches
  and routines and in the context asked for before each message. A routine, watch or workflow
  asks its owner once for each connection it uses, and they stop it on its page. In a room it lists only what
  everyone there has. Where people from outside read, only what an admin opened to them works. A
  setting per agent (`agent_connections`) says whether it uses people's connections: On, Ask
  first or Blocked. In a room it asks, one connection at a time, before it uses what others there do not
  have. An isolated agent uses connections too, with seven tools for them and no other of
  Daimon's but its own memory's.
  A tool that asks first waits for that person's press on a card. In chat, so does managing connections, such as sharing or
  reviewing one. Daimon records
  who used which tool, through which agent, and when, never what was sent. Turn it on with
  `daimon features set connections on --tier workspace`
  ([Connections](docs/connections.md)). An operator makes a signed server a
  connection with `connection` in `DAIMON_MCP_IDENTITY__SERVERS`; a company data server
  is one, and is shared only with Spaces. The credential
  form's check accepts the `connect` and `connection_sign_in` kinds.
  Approval cards for OpenAI and Gemini agents now also show in the web app's chat.
  Once connections are on, capture the tool catalogues of OpenAI and Gemini agents again,
  and add `use_my_connections` and `make_change` where you pin Daimon's tools by name.
  An agent's tool rules for a connection's tools now count even with tool safety or agent rules off, so rules saved earlier for these tools take effect.
  In the web app the Tool servers tab is now Connections, and the old address opens it. An agent
  has one Connections card in place of adding servers, where a person sets On, Ask first or
  Blocked (only a server admin picks On); the profile lists sign-ins to connections.
