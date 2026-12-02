- **Gemini keeps working when its key moves to another Google project.** Google
  keeps Gemini agents and conversations per project, so after a key change they
  read as missing. A template agent is now made again under its own name on its
  next message, and a conversation carries on in a fresh session that starts from
  Daimon's own transcript, instead of every message being refused or the thread
  ending with "start a new thread".
