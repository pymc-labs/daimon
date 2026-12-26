- **A Stripe top-up is credited only when it is paid.** A payment method that
  settles later, such as a bank debit, used to be credited when checkout
  finished, before the money arrived. It is now credited when Stripe sends
  `checkout.session.async_payment_succeeded`, and never when the payment fails.
  Upgrade note: add that event, and `checkout.session.async_payment_failed`, to
  the Stripe webhook endpoint before you deploy; without the first a delayed
  payment stays uncredited. `docs/billing.md` says how to credit one that was
  missed, also after a rollback.
