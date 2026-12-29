- **An agent with a hand-picked tool list can use connections that ask first.** Such an
  agent found the tool that shows the Approve card but could not run it, so it said the
  tool was not available and stopped. With tool safety on, a list of Daimon's tools that
  includes `call_tool` gets `make_change` and `use_my_connections` too, and both still
  ask. Open conversations get them at the next message. Turn either off by name to keep it
  out. If you pinned such an agent's tool catalogue for OpenAI or Gemini, capture it again.
