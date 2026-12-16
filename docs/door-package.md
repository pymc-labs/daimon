# The door package

`daimon-door` is a small Python package for an MCP server that Daimon calls with a signed
identity. It makes every check that is the same for every such server. Your server keeps only its
own tools and its own rule for what each Space opens. Its one dependency is PyJWT.

Daimon itself does not sign a key id or send the audience document. So test a server built on
the package with the contract's recorded examples, as [Test your server](#test-your-server) says.

The rules it checks are Daimon's
[door contract](https://github.com/pymc-labs/daimon/blob/main/packages/testing/daimon/testing/door_fixtures/CONTRACT.md).
Install the package from the Daimon repository, at one commit you choose:

```bash
pip install "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"
```

## What it checks

- **The token, on every request.** The key by its `kid`, with two keys held during a rotation.
  The issuer, your server's name and the lifetime. Each token id is accepted once.
- **The audience document, on every tool call.** The exact string the token signed, for your
  server, naming the token's person, Spaces and policy revision. A version it does not know reads
  as closed.
- **The approval, on every write.** The proof must be one the contract's table accepts, for
  exactly this call. The write then runs on the approved arguments, never on the call's own.
- **The erasure request.** Its token, its body and its operation must agree.

## Use it

```python
from daimon_door import Door, Refused

door = Door(
    "tools", public_key_text, spent=spent_ids,
    writes={"add_note", "post_note"}, needs_a_person={"post_note"},
)

identity = await door.token(authorization)   # every HTTP request: 401 on Refused
call = door.call(identity, params)           # every tools/call
result = TOOLS[call.tool](call.audience, call.arguments)
```

`public_key_text` is what `daimon mcp identity-public-key` prints. `writes` names every tool that
changes something. `needs_a_person` names the writes that run only when a person presses a card.
Give Daimon the same two lists.

`door.token` returns the verified `Identity`. `door.call` checks the document and, for a write,
its approval. It returns the verified `Call`. Its `audience` is Daimon's decision for this call,
and its `arguments` are what the tool runs on.

Each check raises `Refused`. Its `code` says why and never changes, so key your own messages by
it. Its `stage` says how to answer:

| `stage` | Codes | Answer |
| --- | --- | --- |
| `door` | `unknown_key`, `bad_token`, `expired`, `lives_too_long`, `other_route`, `already_used`, `erasure_body_differs`, `erasure_malformed` | HTTP 401; nothing runs |
| `document` | `bad_call`, `document_not_string`, `document_not_signed`, `document_unreadable`, `other_server`, `other_person`, `other_spaces`, `other_policy_rev` | an error result; the tool does not run |
| `approval` | `needs_a_card`, `needs_a_person`, `different_call` | an error result that says nothing changed |

Two examples show the package in a running server. The
[plain example](https://github.com/pymc-labs/daimon/blob/main/docs/examples/signed_server.py)
uses only the standard library, with one read and one write. The
[FastMCP example](https://github.com/pymc-labs/daimon/blob/main/docs/examples/fastmcp_server.py)
wires the same two calls into FastMCP. Copy its `behind_the_door` and replace its tools.

## What your server decides

- **What a Space opens.** Read `call.audience.open_spaces`. Each Space carries its `standing`
  (`member` or `guest`) and its `settings` block for your server. What the keys open is yours to
  define. A call that names no place opens no Space.
- **Who asked.** `call.audience.person.account` is the one id to key a person's saved data by.
  `call.audience.attended` says whether someone is waiting for the answer.
- **What a write answers.** A receipt only, built with `write_result`. When you cannot tell
  whether a write went through, answer `outcome="unconfirmed"`, and Daimon will not repeat it.

Everything the package returns is frozen, except a Space's `settings` and a call's `arguments`.
Those are plain JSON objects from that one call, so you can store a copy as it is.

A version 1 document must carry every field the contract does not mark optional, or it is
refused. Only `own`, `private` and `unlisted_threads` may be left out. Without
`unlisted_threads`, read the strict rule: shut every thread the document does not name.

## Keep spent token ids

Each token is good once. `door.token` hands each token id to `spent` with `retain_until`, the
first whole second at or after the last moment the door accepts that token. Keep the id at least that long.
After it, the token is refused as expired anyway.

Keep the ids in one table that every process of your server shares. `SpentIds` has one method,
`spend`, which is one insert that reports whether it inserted:

```sql
INSERT INTO spent_token_ids (id, retain_until) VALUES (:id, :retain_until)
  ON CONFLICT (id) DO NOTHING RETURNING id
```

A returned row is the first use. Delete rows in small batches, on a timer of your own, never
inside a request. Delete only rows whose `retain_until` passed a margin ago, such as a minute:
the timer's clock may run ahead of the door's.

`MemorySpentIds` is for tests and demonstrations. It forgets every id when the process stops, so
a token could be used again after a restart.

## Lower-level calls

`door.audience` and `door.write` are the two halves of `door.call`, for a framework that needs
them apart. Only the `VerifiedAudience` that `door.audience` returns reaches `door.write`.
`Audience.read` reads a document without its token, for your tests and never for a call.
`accepts` and `Refused.of_proof` are the proof table alone, for a tool that checks its approval
again inside.

## What stays yours

The package checks what Daimon sends. Your company still builds and runs the rest:

- the wiring into your HTTP or MCP framework, such as the FastMCP example's `behind_the_door`;
- the shared table of spent token ids, its cleanup timer, and the swap of keys at a rotation;
- which tools write and which need a person, given both to Daimon and to `Door`;
- what each Space's settings open, each tool's own argument checks, and receipt-only answers;
- erasure, if you take it: finding the person's rows, and answering a retry with its first
  counts.

## Versions

`daimon-door` has its own version, apart from Daimon's. `daimon-door` 0.4.0 reads audience
document version 1. The document's `v` changes only with the wire.

Pin one commit of the Daimon repository, with the install command above. Before you move the
pin, replay the recorded examples against your server on the commit you move to.

## Test your server

The contract's recorded examples are its test cases. Each is a real request, with what a receiver
must do with it. They sit beside the contract in
[`door_fixtures`](https://github.com/pymc-labs/daimon/tree/main/packages/testing/daimon/testing/door_fixtures).
Replay them against your own server.
