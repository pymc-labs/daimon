- **Self-hosted turns run on the models your harness lists.** A self-hosted
  turn now reads the tenant's setup from `daimon selfhosted init` and the
  price the harness lists for its model, frozen when the turn is admitted.
  Upgrading: run `daimon selfhosted init` for each tenant. Self-hosted rows in
  the runtime file and `DAIMON_SELFHOSTED__ADMISSION_ENABLED`,
  `DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` and `DAIMON_BILLING__SELFHOSTED`
  are ignored with a startup warning; turns already admitted settle at their
  old rates. `DAIMON_FEATURES__SELFHOSTED_HARNESS=off` turns self-hosted
  models off.
