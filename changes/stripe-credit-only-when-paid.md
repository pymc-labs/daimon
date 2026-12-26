- **A Stripe top-up is credited only when it is paid.** A payment method that
  settles later, such as a bank debit, used to be credited when checkout
  finished, before the money arrived. It is now credited when Stripe sends
  `checkout.session.async_payment_succeeded`, and never when the payment fails.
  Add that event, and `checkout.session.async_payment_failed`, to the Stripe
  webhook endpoint. Without them a delayed payment is not credited.
