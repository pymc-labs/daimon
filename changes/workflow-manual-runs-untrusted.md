- **Manual runs count as untrusted input** in the Rule of Two, so every workflow
  that sends untrusted input to an unbound write is refused at publish, not
  only those with a webhook, event or mention trigger. A waiver on a For each's
  inner agent is honoured the same way in the validator and at run time.
