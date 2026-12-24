# Operator tokens

An operator token lets an external integration call a few MCP tools over
`/mcp` for one server admin. Mint one with one or more `--scope` flags:

```bash
daimon mcp mint-operator-token --tenant <tenant-uuid> --account <admin-account-or-user-id> --scope tenant:read [--ttl-days 30] [--label <note>]
daimon mcp list-tokens [--tenant <tenant-uuid>] [--kind operator] [--all]
daimon mcp revoke-token <jti>
daimon mcp set-token-scopes --jti <jti> --scope <scope-to-keep>
```

The default lifetime is 30 days and the maximum 90. With `promo:create`, an
optional `--max-issued-usd` sets a ceiling in whole cents. Server admins can
also mint, list and revoke tenant-scope tokens from **Who answers where** in
the setup panels. Those tokens last 30 days, are shown once and never carry
`promo:create`. `set-token-scopes` only removes scopes. To add one, mint a new
token.

| Scope | Tools |
| --- | --- |
| `tenant:read` | `get_tenant_summary`, `list_channel_budgets`, `get_channel_budget`, `list_channel_skills`, `list_agent_tool_rules`, `list_environments` |
| `channels:write` | `set_channel_budget`, `clear_channel_budget`, `set_agent_default` and `clear_agent_default` (channel defaults only), `set_channel_rule`, `set_agent_rule`, `set_channel_environment` and `clear_channel_environment` (channels only), `add_channel_skill`, `remove_channel_skill`, `set_agent_tool_rule`, `clear_agent_tool_rule` |
| `agents:archive` | `archive_channel_copy` |
| `promo:redeem` | `redeem_promo_code` |
| `issues:read` | `get_ops_overview`, `list_issues`, `get_issue` |
| `artifacts:data` | `artifact_list`, `artifact_db_query`, `artifact_db_write` |
| `away:write` | `replace_away_statuses` |
| `token:renew` | `renew_operator_token` |
| `promo:create` | `create_promo_code`, `list_promo_codes`, `revoke_promo_code` (deployment-wide) |

On each request the token must be unrevoked and unexpired, and its account must
still be a server admin. For Discord, Slack and Teams accounts Daimon asks the
platform, and reuses an answer for 30 seconds, so a demoted admin's token stops
working within about 30 seconds. `revoke-token` stops it on its next request. An
operator token cannot open a billing checkout. It is rate limited by
[`DAIMON_MCP__OPERATOR_CALLS_PER_MINUTE`](configuration.md#daimon_mcp__operator_calls_per_minute).
Tool details are in [mcp-tools](mcp-tools.md).

## Renew a token

A feed that runs unattended, such as the [away status](away.md) feed, stops when
its token expires. Mint it with `token:renew`, and it can swap itself for a fresh
token without a person.

1. Within 30 days of expiry, the integration calls `renew_operator_token` with
   the old token. An earlier call is refused with the date from which it works.
2. It stores the `token` in the result and uses it from then on. The result
   also has the new `jti` and `expires_at`.

The new token has the same account, workspace, label and lifetime as the old one
(at most 90 days), starting at the call, and the caller's current scopes. The old
token works until its own expiry, so a call can be repeated if storing the new
one failed.

A token and everything renewed from it form one
family, and a renewal revokes every other live token of the family, so at most
two are live: the caller and its new one. Revoking or narrowing either one
applies to the whole family. `list-tokens` shows the first token of the family as
`renewal_root`.

`token:renew` cannot go with `promo:create` or an issuing ceiling, so
deployment-wide money power never renews itself. Renewal passes the same admin
check as every call, so a demoted admin's token cannot renew once that check
fails. Revoke the token when an admin leaves. Removing `token:renew` with
`set-token-scopes` stops renewal and keeps the token until it expires.
