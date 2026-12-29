- **A workflow can start on any message in Discord and react to it.** A
  message trigger fires on each new message a person writes, in the channels
  you name or wherever its `match` expression passes, with no tag of Daimon
  needed. A `react` on a Post or Finish step puts an emoji on the message that
  started the run. For example, a workflow can react with 🏖️ when someone who
  is away is mentioned. It runs as the person who published it, only where
  they can read, and takes 60 messages a minute. Daimon gives it no text or
  files in a channel kept to its own agents. See
  [Messages](workflows-advanced.md#messages).
