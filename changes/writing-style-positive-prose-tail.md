- **Default agent writing style and chat reply contract.** The default agent now carries
  register-calibrated prose guidance (avoiding both boilerplate AI phrasing and clipped
  staccato fragments) alongside a chat reply contract delivered at the end of each chat turn
  after `<user_query>`. Credential guidance is scrubbed of em dashes and placed below each
  agent's persona and writing instructions while keeping the untrusted-content safety rule
  first. Deploying this update rewrites stored system prompts on the next guidance backfill
  or reconcile.
