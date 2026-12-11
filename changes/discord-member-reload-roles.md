- **Stored Discord roles wait for the member list to reload.** After the bot
  reconnects, each server's stored roles count as unknown until its member list
  loads again, and a load that fails or times out keeps them unknown until a
  later one succeeds. Meanwhile a team room an admin marked reads as before the
  mark, and the `asker` claim is left out. A member's own role change restores
  that member at once.
