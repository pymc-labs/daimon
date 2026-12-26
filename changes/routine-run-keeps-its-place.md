- **A routine that runs while Daimon is busy keeps its place.** When Daimon's
  database was slow at the moment a routine started, the run could begin
  without knowing which room it belonged to. Every connection the routine tried
  to use then answered "I can't check who would read this. Try again in a
  moment.", and trying again did not help until the next run. The routine now
  waits for that check, so it starts with its room, or fails as a whole if the
  database cannot answer.
