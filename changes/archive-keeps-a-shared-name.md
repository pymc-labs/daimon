- **Archiving an agent leaves a newer agent of the same name alone.** When an agent with the
  same name was made or renamed while an admin archived the older one, Daimon could remove
  the name's rule, channels and picture, so the newer agent lost its limits. Daimon now
  checks which names are still used after the archive is done. Only if that check fails does
  it go by the list it read before the archive.
