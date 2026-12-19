- **Self-hosted models with no listed output limit are no longer refused.** The
  harness asks such a model for 8,192 tokens, or 32,000 for a reasoning model,
  instead of the whole context window, which gateways refuse. Set
  `max_output_tokens` in the providers file for a model that allows less or more.
