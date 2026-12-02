- **The Discord gateway measures whether room facts could be updated in place.** A
  published read logs `discord.audience.shadow_fold`, which compares the events since the
  last compared read, folded into that read, with what Discord says now: the events by
  kind, those that could not be folded, and how many rooms the folded events leave more
  open, more closed or equal to the read. When any room is more open,
  `discord.audience.shadow_more_open` warns with its room ids. Room facts and their
  withdrawal are unchanged; the lines carry counts, kinds and ids, never names or message
  text.
