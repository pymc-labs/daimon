- **Choose which self-hosted models a workspace offers.** An admin picks
  from the harness's current models in the web app's provider settings, asks
  Daimon in chat, or sets `--selfhosted-models` on `daimon tenants
  backend-policy`. A model off the list is not shown, picked or run. Model
  lists in the web app group models by provider and show a price or Free.
  `daimon tenants access-policy set --clear` refuses to drop the list unless
  `--drop-selfhosted-models` is given.
