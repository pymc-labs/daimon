- **Away status, with a reaction when a message mentions someone away.** People set their
  own with `/away until <date>` (`limited: true` for limited availability) and end it with
  `/back`; a feed can push statuses with the `replace_away_statuses` tool and an operator
  token with the new `away:write` permission. With the Away reactions feature on, a new
  message in an internal Discord room that mentions someone away gets 🏖️ (🐢 for limited).
  It is off by default
  ([Away status](docs/away.md)).
