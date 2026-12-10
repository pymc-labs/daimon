- **Server history follows Discord's room permissions as they change.** The bot keeps the copy's
  list of who reads each room, direct chats with the bot included, in step with the server.
  Each answer is checked once more just before the agent gets it. A change to room
  permissions, to a channel rule, or that turns Server history off, saved before that check, stops
  the answer: the agent works it out again, or says to try again in a few seconds while
  permissions are still changing. A change saved after that check does not take back an
  answer already given. What the copy holds (a message deleted, a day hidden, a room the copy
  can no longer read) is as of the statement that read it. A question that takes more than 15
  seconds returns nothing and asks for a shorter period.
