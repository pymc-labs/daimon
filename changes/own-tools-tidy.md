- **Two tools to fix or delete what an agent posted.** `fix_post` replaces a message's
  text, renames a thread, or archives or reopens one, and answers with the old and the
  new value. `delete_post` deletes a message, a whole reply, or the agent's own messages
  in a thread, and waits for the person to approve every delete; a routine or workflow
  run cannot use it. A post is named by its id or link, and `fix_post` can take the
  latest post in a place named by name, id or link. They do the jobs of the older tidy tools with the same checks
  and limits, for agents given the reshaped tools; other agents keep the older tools.
