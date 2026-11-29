- **An agent on OpenAI starts when one of its skills has quotes in its description.**
  OpenAI refused the whole conversation when a skill's description used an escaped
  quote, so the agent never answered. Daimon uploads that description without escapes,
  uploads its earlier OpenAI copies of skills again, and leaves out only a skill that
  OpenAI would still refuse.
