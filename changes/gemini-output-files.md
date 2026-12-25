- **Gemini sends the files a run meant to share.** Files in `outputs/` come
  first; without any, new work files are sent. A chat reply sends or offers at
  most ten files. Files in `outputs/` past the ten arrive with later replies
  that run a tool: ask to list that folder. Other work files past the ten do
  not: ask for one to be put in `outputs/`. A work file whose upload failed, or
  whose Teams offer expired, goes with a later reply, unless that reply itself
  reaches ten; then the notice covers it. Hidden files, dependency and build
  folders, cloned repositories and Python environments stay out. Discord,
  Slack, Teams and the web say when a reply reached the limit, and name the
  links that could not be sent. Teams and the web now also name a file too
  large to send, which stays saved, so you can ask for a smaller version.
