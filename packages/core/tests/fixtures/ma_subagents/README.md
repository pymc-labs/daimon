Recorded 2026-10-31 from the staging Managed Agents API. Every value is `observed`.
A Sonnet 5.5 lead with a `coordinator` roster of one Haiku 5.5 agent.

- `fanout.jsonl`: the primary stream of one turn that delegated to two threads in parallel.
- `threads.json`: `GET /v1/sessions/{id}/threads` after that turn.
- `thread_events_<suffix>.json`: `GET /v1/sessions/{id}/threads/{thread}/events` for each of them.
- `interrupt.jsonl`: the primary stream of a fan-out stopped by one session-wide `user.interrupt`.
