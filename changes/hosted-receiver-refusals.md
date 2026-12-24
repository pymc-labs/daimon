- **Keep OpenAI and Gemini turns running when a data server is unavailable.**
  On a declared data server address, Daimon returns an empty tool list and a
  tool error for calls it cannot serve. The agent's own connector still takes
  priority on a shared name.
