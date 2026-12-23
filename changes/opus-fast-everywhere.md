- **Opus 5.5 fast shows its own name and price everywhere.** The cost line of a
  reply and `get_turn_cost` used the standard rate, half the real cost, and the
  web app showed the standard name. Picking Opus 5.5 for a conversation always
  runs it at standard speed. Creating or editing an agent refuses
  `speed: "fast"` on a model that has no fast price, and refuses a misspelled
  model option instead of dropping it.
