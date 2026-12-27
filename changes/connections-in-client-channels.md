- **A client's connection works only in that client's channel.** Where people from
  outside read, a connection works once an admin opened it in that channel, by
  asking an agent there or under **People from outside** in the web app. Until then
  nobody there can use it or learn that it exists, not even from a number in a name.
  `daimon connections move` opens each moved server where its agent was used and
  still answers, and its dry run names those channels
  ([Connections](docs/connections.md#use-connections-through-an-agent)).
