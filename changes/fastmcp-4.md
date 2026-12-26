- **Daimon's server moves to FastMCP 4 and the MCP SDK 2.** People who are
  already signed in with Discord or Slack stay signed in; Claude, Codex and VS
  Code connect as before, and the tools they list are the same. Someone who is
  in the middle of signing in when the update goes out sees "Authorization
  session mismatch" on the last page and starts the sign-in again. A company
  data server on FastMCP 3 keeps working. Self-hosted agents talk to Daimon
  through the new SDK; a data server or connector that answers an unknown
  request with a server error (HTTP 5xx) instead of a protocol error cannot be
  used by a self-hosted agent.
