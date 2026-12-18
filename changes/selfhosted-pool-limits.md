- **The self-hosted pool bounds each conversation.** A conversation's container
  may call only the models its turns named, with at most 16 model requests and
  64 proxy connections open. A container still busy 15 minutes past its turns'
  deadlines counts as idle, and the manager replaces containers of an older
  image after a restart.
