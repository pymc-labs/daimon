- **Self-hosted turns run on the models your harness lists.** `daimon
  selfhosted init` reads the harness's model list and prices, and a turn's price
  is frozen when it is admitted. A request bills the cost the gateway reports,
  never more than that price, plus the setup's infrastructure cost; a free
  model bills only the infrastructure cost. When the model lists no
  cache-write or search rate, a reported cost bills as reported; with none
  reported, cache writes bill at the input rate and a search stays pending. Usage reported after its reply ended bills
  that reply's person, and the scheduler reads it when nobody writes again. A
  reply stops once its bill before markup, infrastructure included, passes the
  setup's reply limit, 0.50 USD unless set. Spend limits, allowances and
  summaries count each request at the cost it billed, and requests billed
  before the upgrade still count as zero.
  Upgrading: run `daimon selfhosted init` for each tenant, pick again any
  agent, conversation or channel pin saved with a model id that lacks its
  provider, and reach the harness with a bearer token, not Entra sign-in or a
  session pool. Self-hosted rows in the runtime file,
  `DAIMON_SELFHOSTED__ADMISSION_ENABLED`,
  `DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` and `DAIMON_BILLING__SELFHOSTED`
  are ignored with a startup warning, and turns already admitted settle at
  their old rates. `DAIMON_FEATURES__SELFHOSTED_HARNESS=off` turns self-hosted
  models off.
