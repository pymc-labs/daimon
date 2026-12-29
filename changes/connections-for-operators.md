- **Before you upgrade to connections:** capture the tool catalogues of OpenAI and Gemini
  agents again. Where you pin Daimon's tools by name, add `use_my_connections` and
  `make_change` if the list lacks `call_tool` or tool safety is off. An agent's tool
  rules for a connection's tools count even with tool safety or agent rules off.
  `connection` in an entry of `DAIMON_MCP_IDENTITY__SERVERS` makes a signed server a
  connection.
