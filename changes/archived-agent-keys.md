- **Agent archive controls revoke credentials.** Archiving an agent or its
  channel copy through Daimon's controls revokes every live agent credential,
  including one issued to a running turn. While a channel is kept to its own
  agents or an agent rule exists, a call acting as an agent Daimon can't find
  reads no channel or conversation and lists no channels or conversations, as it
  already could not post. A polled watch paused by an archived agent tells its
  owner to make a new watch with another agent.
