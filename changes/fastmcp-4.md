- **Daimon's server moves to FastMCP 4 and the MCP SDK 2.** People who are already signed in
  with Discord or Slack stay signed in; this was tested with sign-ins made before the update.
  Clients that connect with the usual handshake (protocol versions 2024-11-05 to 2025-11-25)
  list and call the same tools as before, and a client that tries the newer stateless revision
  is told to use the handshake instead. Real Claude, Codex and VS Code apps were not tried. Someone
  in the middle of signing in when the update goes out sees "Authorization session mismatch" on
  the last page and starts the sign-in again, and a browser that had already approved an app is
  asked to approve it once more. The tools offered at the Discord and Slack sign-in addresses now
  carry Daimon's titles. A data server or connector that answers an unknown request with a server
  error (HTTP 5xx) instead of a protocol error cannot be used by a self-hosted agent.
