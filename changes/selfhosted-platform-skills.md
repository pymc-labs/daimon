- **Self-hosted agents keep the platform, agent and channel skill settings, and read Office files.**
  Platform skills can be switched on or off for a self-hosted agent, and a reply
  leaves out the skills of any group set to Off, as it does for a Claude agent.
  Word, PowerPoint, Excel and PDF skills are Daimon's open copies, with no
  notice that they are unavailable, and the agent image carries the libraries
  they use. A default agent on an install with no Anthropic key keeps its own
  skills, and `daimon defaults apply` gives them to one created before.
