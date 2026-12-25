- **Self-hosted turns run on the models your harness lists.** `daimon selfhosted
  init` reads the harness's model list and prices, and a turn's price is frozen
  when it is admitted. A request bills the cost the gateway reports, on a model
  priced by report, or else its listed rates, plus the setup's infrastructure
  cost; a report above ten times what the listed rates allow bills that bound,
  logs a warning and counts under `capped_calls` in `daimon usage turns`. A free
  model bills only the infrastructure cost. With no cost reported, the frozen
  rates bill: cache writes with no listed rate at the input rate; a search with
  no listed rate stays pending, or bills 0.05 USD in an estimate. A request the
  gateway never reports bills the harness's estimate at the frozen price, marked
  as an estimate wherever a cost is shown (the footer, the billing panel, the
  credits page, agent and channel lists, allowances, credit reports, `daimon
  usage turns`), replaced by the gateway's record if the harness named its generation and the
  record appears within a day. Usage
  reported after its reply ended bills that reply's person, and the scheduler
  reads every request, even one run after the reply's last read failed or in a
  reply nobody pays for, when nobody writes again; the cost of an agent chat
  conversation, a web chat reply, a long job, a workflow run and a turn follows
  each read, a request not measured yet at its estimate, marked. A reply stops
  once its bill before markup, infrastructure included, passes the setup's reply
  limit, 0.50 USD unless set. Spend limits, allowances and summaries count each
  request at the cost it billed, and requests billed before the upgrade still
  count as zero. Upgrading: run `daimon selfhosted init --harness-url <url>` for
  each team (`--tenant-id` names the team, `--auth-ref` the variable that holds
  its harness token), pick again any agent, conversation or channel pin saved
  with a model id that lacks its provider, and reach the harness with a bearer
  token, not Entra sign-in or a session pool. Self-hosted rows in the runtime
  file, `DAIMON_SELFHOSTED__ADMISSION_ENABLED`,
  `DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` and `DAIMON_BILLING__SELFHOSTED`
  are ignored with a startup warning, and turns already admitted settle at their
  old rates. `DAIMON_FEATURES__SELFHOSTED_HARNESS=off` turns self-hosted models
  off.
