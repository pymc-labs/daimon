- **A workflow step picks its own model on every provider.** On OpenAI, Gemini
  and self-hosted places a step can name any model that provider offers, not
  only its channel's; it runs on that model while the channel's pick stays as
  it was. Publish and the run refuse a model the provider doesn't offer.
