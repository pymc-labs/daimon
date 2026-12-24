- **Company data in workflow steps.** An Agent step on Claude that works in a
  Discord channel or public thread can read company data there, under the rules
  that chats and routines follow. The person it runs for and the workflow's author
  must both have access. In a room only the team can read, a step can also change
  data with nobody confirming, but only what its scoped writes allow. An admin
  approves each scope before it runs, and Daimon never retries a step by itself
  after a change that may have been made.
