- **An operator can replace a routine's prompt without taking the routine over.**
  `daimon routines reword` keeps the routine's owner, destination and sandbox tools opt-in,
  where an edit in chat moves the routine to its editor. It previews a diff first, applies
  only over the text and revision the operator previewed, and refuses while a run or
  delivery is in progress. The audit log keeps the reason and both hashes, never the prompt
  ([Routines](docs/routines.md#who-may-do-what)).
