- **Stored Discord roles wait for a fresh member-list reload.** When a gateway
  READY starts a reload, each server's stored roles count as unknown until its
  member list loads again. A failed or timed-out load leaves them unknown until
  a later reload succeeds. A newer READY replaces a still-running reload. While
  roles are unknown, a team room an admin marked reads as before the mark. A
  member's own role change restores that member at once.
