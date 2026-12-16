- **Admins decide a member's workflow publish in chat.** When a member's Publish needs an
  admin's approval, up to three admins who may decide it get a card by direct message on
  Discord, Slack or Teams saying what the workflow does, what approving allows and who
  asked, with Approve and Decline, which takes an optional note on what to change. Every
  admin's card, and the member's card where they pressed Publish in chat, then show the
  outcome, or that a newer request replaced it. A member who asked from the web app or
  over MCP gets it by direct message, and is told where it will show when they ask. The
  workflow's page and `get_workflow` show the latest answer, who gave it and their note.
  Over MCP, `publish_workflow` files the same request and names who has it, and admins use
  `list_publish_requests` and `decide_publish_request`; in a chat turn that puts the card
  in the thread for an admin to press.
