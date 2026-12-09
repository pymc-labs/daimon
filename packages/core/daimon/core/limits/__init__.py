"""Rate budgets shared by every process that calls one provider for one key.

`daimon.core.limits.discord_budget` is the budget of each Discord bot, kept in Postgres and
drawn on by the clients that read a Discord server in the background.
"""
