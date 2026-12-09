- **Demo chat: try it on your own machine with one command.**
  `docker compose -f compose.demo.yml up --build` starts Postgres with pgvector and
  an MCP server answering from a made-up workspace, on 127.0.0.1 only, with no chat
  platform, no model key and no outside call. It skips Daimon's default agents,
  which need a model provider's key. A scripted conversation then reads, searches
  by words and by meaning (on made-up embeddings, not a real model's), renames a
  day and undoes it, as two people in different places:
  `docker compose -f compose.demo.yml --profile script run --rm converse`.
