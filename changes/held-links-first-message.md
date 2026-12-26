- **Imported account links reach people when they first use Daimon.** An import
  keeps the company email and GitHub account of a person who has no Daimon
  account yet. Those links now move to their account when Discord, Slack or
  Teams first brings them to Daimon. An account made before this release keeps
  its waiting link until an operator runs `daimon cutover links import` once
  more. A link stays waiting if another account has the same email or GitHub
  account, or if it waits for two chat accounts.
