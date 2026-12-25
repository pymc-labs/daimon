- **Removing an agent's shared token in the web app removes it everywhere.**
  Copies of the token stayed in people's Claude vaults, so Claude agents could
  go on using a token an admin had removed. Daimon now deletes those copies too.
  If one can't be deleted at once, the web app says so, and it goes before
  Claude can use it to answer that person again. People's own sign-ins stay.
  Servers that Daimon signs in to itself no longer offer a token field.
