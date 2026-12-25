- **Removing an agent's shared token in the web app also removes its copies.**
  Copies of the token stayed in people's Claude vaults, so Claude agents could
  go on using a token an admin had removed. Daimon now deletes those copies too.
  If some can't be deleted, the web app says whether they go by themselves or
  whether you should cancel the token at the service it came from. Disconnecting
  a server in chat now says the same instead of failing. People's own sign-ins
  stay. Servers that Daimon signs in to itself no longer take a token, in the web
  app or in chat. A session opened with `daimon sessions create` now gets the
  agent's shared tokens, and `daimon run` brings them up to date.
