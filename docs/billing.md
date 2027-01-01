# Billing and credits

Daimon records model usage and checks each tenant's balance before work runs. Administrators can set spending limits for a person, group, channel, or tenant.

## What is metered

The unit is one model call, not one turn. A turn can make several calls. Daimon records and debits each call once, including calls made after a stream disconnects or an interruption. Calls that use a model for media or classification are metered too.

A self-hosted request on a model priced by report is billed the cost its gateway reports, and on any other model its listed rates, plus the [infrastructure cost](self-hosted-harness.md#connect-daimon-to-a-harness) you set. A reported cost above ten times what the listed rates allow, as admitted, bills that bound instead. The request logs a warning, and `daimon usage turns` counts it under `capped_calls`.

With no cost reported, the price when the turn was admitted bills: cache writes with no listed rate at the input rate. A search with no listed rate stays pending, or bills 0.05 USD in an estimate. Every spend that holds such an estimate is marked "(estimate)" wherever it is shown. A free model bills only the infrastructure cost.

A self-hosted request bills the person, channel and agent of the reply that made it, even when the harness reports it later. If nobody writes in that conversation again, the scheduler reads every request in it until that reply could have ended, retrying for up to a day while the harness is unreachable. These reads never take a place in the harness that a reply could need, except in that day's last hour.

A request the harness closed with its own estimate is read ten minutes more. The scheduler reads those of a reply nobody pays for too, which still bill nothing.

A self-hosted request billed by an estimate that a record may still replace is read a few times over the day, and starts its conversation's container only while the harness has a free slot.

The cost of an agent chat conversation, a reply, a long job and a workflow run follows each read, a request not measured yet at its estimate, marked.

Thread titles, reply checks and owner notices run on the setup's side-call model; each is checked against the balance and limits first and billed as one request. See [the self-hosted harness](self-hosted-harness.md#know-the-limits).

A request the harness never reports bills its estimate, marked, once the scheduler stops reading it. Without an estimate it stays pending, never recorded as zero. A gateway that keeps records, such as OpenRouter, settles an estimate to the recorded cost if the harness named its generation and that record appears within a day; any other estimate is final. Use `daimon usage pending <tenant-uuid> --limit 1000 --json` to review usage that still needs reconciliation. Add `--cursor <next-cursor>` to read another page. The command is read-only.

## The gates

Before a turn starts, Daimon checks the tenant's balance, the channel budget, then the person's allowance. A long job also has its own limit. A denial stops the turn with a notice. Daimon does not switch to a cheaper model to get around a limit. Routines, wakes and MCP-started turns use the same checks.

Every tenant starts in `prepaid` mode and needs a positive balance. An operator can set `operator_funded` when the deployment pays for usage. Debits still accrue and the balance may go below zero. Returning to `prepaid` restores the balance check; it adds no credit.

```bash
daimon tenants funding-mode discord <guild-id> operator_funded
daimon tenants funding-mode slack <team-id> prepaid
daimon tenants list --json
```

GPT and Gemini usage at a listed price is charged at the price of the UTC day Daimon first recorded it, even when it is charged or corrected later. The charge counts in that day's period, for the person and channel the usage was first recorded for. Once usage is charged, a correction keeps that charge's date, person and channel, and is priced at that date. Usage an older version stored without them takes those of whoever settles it.

If no listed price covers that day, the whole charge stays pending; a correction that the day's price cannot price also waits, and the earlier charge stands.

Finish an upgrade to this version on all processes together: an older version running beside it, or a rollback after a price change, can leave a late correction waiting or a person's recorded spend different from the balance. After the upgrade, usage that was pending can be charged. Charges already made are not redone. A later correction to an old charge can move its recorded usage to another allowance period, while the charge keeps its date. A reply's shown cost and the daily limits can still use the price of a later day.

When metering cannot confirm usage, Daimon leaves the amount pending. Review pending rows and correct the underlying provider or configuration issue before relying on a balance report. To inspect settled activity, use `daimon usage turns <tenant-uuid> --days <days> --json`; it is usage telemetry, not the charge ledger.

## Channel budgets

An administrator can cap spend in a channel. Without a budget, the channel has no separate limit. A thread counts toward its parent channel.

```bash
daimon channels budget set <platform> <workspace-id> <channel-id> <amount>
```

Budgets apply to Discord, Slack and Teams channels. They do not apply to Teams one-to-one chats. The window can be monthly, total since its start, or fixed between start and end dates. A running turn may finish after reaching the limit. Set `--on-limit alert` to report at each limit interval without stopping turns.

Members can read a channel budget. Only platform administrators can list, set or clear one, and each change is audited. A refused chat turn can notify server administrators. `DAIMON_BUDGET_NOTICES` controls those notices for a tenant ([configuration](configuration.md#daimon_budget_notices)).

MCP turns and routines without a channel do not use a channel budget. A channel-bound MCP key or an agent rule that names a channel is charged to that channel.

## Allowances

An allowance sets how much metered usage may be charged to a person, group, invitation, or agent. It can cover a calendar month or all usage since it began. Administrators manage allowances in chat.

<!-- knowledge: web -->
In the web app, open **Credits** to manage allowances.
<!-- /knowledge -->

When multiple allowances apply, Daimon chooses the most specific one in this order: the person's allowance, the invitation, then a group. If several allowances of the same kind apply, the one with the most room governs. A member without an allowance is not limited by this check. A visitor without one cannot run a turn.

<a id="caps"></a>

A monthly cap is checked in addition to the governing allowance. A cap for a person replaces the default cap for everyone, including visitors. A turn is refused when either limit has no room left.

The CLI can set the default monthly cap for a tenant or a cap for one person:

```bash
daimon tenants cap discord <guild-id> <amount>
daimon tenants cap discord <guild-id> <amount> --user <platform-user-id>
```

## Promo codes

A server-wide code credits the tenant. A channel code credits the channel where a platform admin redeems it. Only a platform admin can redeem a code through `/billing`. Operators can create and list codes with `daimon promo`. Save the new code when it appears, as the command prints it once.

## Balance, usage and recovery

A turn admitted while the balance has room can finish after its debits bring the balance below zero. Concurrent turns therefore affect the final balance. Turns that reach the tenant's concurrency limit wait for a slot, then run the checks again.

Operator and system sessions may be billing-exempt. A command that uses an existing chat session is still charged according to that session's tenant. A session created outside a tenant is not settled to a tenant balance.

Headless MCP sessions can finish without a reader. The scheduler settles completed usage by default; `DAIMON_SCHEDULER__USAGE_SWEEP_ENABLED=false` disables that sweep ([configuration](configuration.md#daimon_scheduler__usage_sweep_enabled)). To review older usage that predates settlement, first run a dry review, then apply only after checking the result:

```bash
daimon usage settle-backlog --internal <tenant-uuid>
daimon usage settle-backlog --internal <tenant-uuid> --apply
```

Applying twice does not debit a row twice. Keep the command's receipt with the deployment's billing records.

## Stripe top-ups

Daimon credits a top-up when Stripe calls `<MCP root>/webhooks/stripe`, signed with the secret in `STRIPE_WEBHOOK_SECRET`. Enable these events on that endpoint: `checkout.session.completed`, `checkout.session.async_payment_succeeded`, `checkout.session.async_payment_failed`, `charge.refunded` and `charge.dispute.created`.

Daimon credits a session only when Stripe reports it paid. A delayed payment method, such as a bank debit, completes the session before the money arrives; the credit follows when `checkout.session.async_payment_succeeded` arrives. A failed delayed payment is never credited.

Enable `checkout.session.async_payment_succeeded` before you deploy this behaviour. Without it, or after a rollback to a release that ignores it, a delayed payment is taken and stays uncredited. Then do one of these, never both, because a credit by hand does not stop the event from crediting again:

- Enable the event, run a release that reads it, and resend it from Stripe. This is the better way: a later refund still finds the credit.
- Credit it by hand:

```bash
daimon tenants credit <platform> <workspace-id> <usd> --note "<Stripe payment id>"
```

A delayed payment that an older release already credited, and that then fails, keeps its credit. Daimon logs `stripe.webhook.async_payment_failed` with the payment id. No command takes a credit back, and there is nothing to refund at Stripe.

## Long jobs

[Long jobs](long-jobs.md) charge the job owner and pass the balance and allowance checks. Their own limit is checked during the run. A job that reaches its limit stops with `over_budget`.

## Related settings

Billing settings use the `DAIMON_BILLING__` prefix ([configuration reference](configuration.md#billing-policy)). Tenant credit and caps can be managed with the CLI. This page does not document provider rates or payment terms; use the billing controls configured for your deployment.
