- **Opus 5.5 fast shows its own name and price everywhere.** The cost line of a
  reply and `get_turn_cost` used the standard rate, half the real cost. A model
  that has no fast price refuses `speed: "fast"`, and `create_agent` and
  `update_agent` refuse a misspelled model option instead of dropping it.
