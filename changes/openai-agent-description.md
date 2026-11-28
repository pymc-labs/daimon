- **OpenAI agents with a description can answer again.** Starting a turn on an agent
  that had a description failed as unsupported, because OpenAI agents have no
  description field. The description is now left out of the OpenAI copy instead of
  refusing the agent.
