- **A workflow can read company data without running an agent.** An Action step can now call a
  read tool of a company data server, so a workflow that checks it every few minutes costs
  nothing for a model. Pick the tool in the Action and set the workflow's default agent. The
  later steps get the server's answer as it was sent. The same rules hold as for an Agent step:
  the person who published it must be allowed to read the data in the place where the run
  works, their agent must be allowed to use the tool, and each read is recorded. An Action only
  reads. A change to company data still needs an Agent step, and polls can't use company data.
  Either kind of step loses company data as soon as its person is suspended.
