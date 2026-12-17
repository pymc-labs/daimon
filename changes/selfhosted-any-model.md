- **Self-hosted turns run on the models your harness lists.** A self-hosted
  turn now reads the tenant's setup from `daimon selfhosted init` and the
  price the harness lists for its model, frozen when the turn is admitted.
  A request bills the cost the gateway reports, never more than that price,
  and a reply stops once it passes the setup's per-reply spend limit.
  Upgrading: run `daimon selfhosted init` for each tenant. Self-hosted rows in
  the runtime file and `DAIMON_SELFHOSTED__ADMISSION_ENABLED`,
  `DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` and `DAIMON_BILLING__SELFHOSTED`
  are ignored with a startup warning; turns already admitted settle at their
  old rates. `DAIMON_FEATURES__SELFHOSTED_HARNESS=off` turns self-hosted
  models off.
  Spend limits, allowances and summaries count each self-hosted request at
  the cost it billed, infrastructure included; requests billed before the
  upgrade still count as zero. A `free` model bills only infrastructure, even
  when it reports cache writes or web searches. When one request of a reply
  cannot be priced, the per-reply limit still counts the others.
