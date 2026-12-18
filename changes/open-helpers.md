- **Agents ask any agent the person may use.** An agent no longer has a helper
  list: it may ask any other agent the person may use in that place, with no
  setup and no approval. The `set_agent_helpers` tool, the helper picker on the
  web canvas and the `PUT /agents/{agent_id}/helpers` route are gone, and an
  agent's config no longer carries `helpers` or `can_edit_helpers`. Admins can
  turn the new **Ask other agents** setting (`ask_agents`) off for the
  workspace, an agent or a channel; it is on by default, and an agent with it
  off still asks copies of itself. A helper's write skips its approval card only
  when both the asking agent's and the helper's Approvals allow writes. An agent
  can call `fork_agent` with `as_helper` to make a copy to ask, for example on
  another model; switching that copy's model never moves the conversation to it.
