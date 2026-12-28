- **You decide in chat what your agent asks to publish.** An agent's own key never publishes
  a workflow: it asks. The workflow's owner, the person whose agent asked and the admins
  picked for it get a card by direct message on Discord, Slack or Teams. It says what the
  workflow does, what approving allows and who its runs act as, with Approve and Decline,
  which takes an optional note on what to change. Every card then shows the outcome, or that
  a newer request replaced it. The workflow's page and `get_workflow` show the latest answer,
  who gave it and their note. Over MCP, `publish_workflow` files the request and names who
  has it, and `list_publish_requests` and `decide_publish_request` answer it; in a chat turn
  that puts the card in the thread for the person to press.
