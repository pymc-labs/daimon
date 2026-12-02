- **A Discord change no longer makes every room of the server unknown, unless it opens a room.** A
  member, role, channel or owner change that only makes rooms contained or narrow updates
  those rooms at once and leaves every other room as it was; a change that alters no room's
  facts changes nothing. A change after which a room would open (its last outsider leaves, a
  private room is opened, a new room) still makes every room of the server unknown until the
  check that follows within seconds, so a turn, an answer or a routine's delivery waits for
  that check instead of getting the room's old answer. The whole server also becomes unknown
  when Daimon cannot apply a change with certainty, when the change may alter what Daimon
  itself can see (its own roles, a role it holds, @everyone, the owner), and, until the bot
  restarts, for every change on a server where a read once disagreed with the changes applied
  before it or could not be compared with them (`discord.audience.in_place_stopped`)
  ([Contained and narrow rooms](docs/outside-people.md#contained-and-narrow-rooms)).
