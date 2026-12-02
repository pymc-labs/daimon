- **A server's membership changing no longer loses an answer Daimon is working on.** On
  Discord with Rooms with outside people on, a member, role or channel change makes Daimon
  check every room again, which takes a second or two. An answer, a routine's delivery, an
  agent's post to a channel or a private answer that falls in that gap now waits for the new
  check instead of treating the room as one outsiders can see. If outsiders can see the room
  now, the answer is still held back and its card says so. If the check does not come back
  within about 20 seconds, the answer is not posted, and its card says Daimon couldn't check
  who can read the room and asks you to try again. Neither card later changes to "Daimon
  restarted"
  ([Contained and narrow rooms](docs/outside-people.md#contained-and-narrow-rooms)).
