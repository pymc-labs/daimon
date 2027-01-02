- **A role taken away on Discord stays away.** When a member lost a role or left
  just after sending a message, Daimon could still count the old state for up to
  30 seconds. It now takes in what Discord says of its members in the order in
  which Discord sends it, and after a lost connection it asks Discord again.
