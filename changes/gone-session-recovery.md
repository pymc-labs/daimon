- **A conversation whose session is gone carries on in a new one.** When the session
  behind a conversation no longer existed, the next message could fail with "Daimon's
  AI service couldn't accept the request", and so could every message after it. Daimon
  now starts a new session, brings the earlier conversation into it where it can still
  be read, and answers the message.
