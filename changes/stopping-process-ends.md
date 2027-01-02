- **A stopping process no longer hangs on a silent database.** When the network
  to the database goes silent, Discord, Slack, Teams and the scheduler now still
  end, so that their supervisor can start them again. A chat process that has not
  ended 100 seconds after its stop began exits with an error. Teams has 200
  seconds while `teams_message_lifecycle` is off, because its turns get their
  minute only after the open requests. The scheduler first finishes the work under
  way and then has 200 seconds to close.
