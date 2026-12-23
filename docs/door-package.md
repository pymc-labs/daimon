# The door package

`daimon-door` checks signed requests to an MCP server. Your server supplies its tools and
the rule for what each Space opens. The package depends on PyJWT.

Daimon does not sign the audience document yet. The package refuses today's tokens, so test
with the contract's examples, as
[Test your server](#test-your-server) says.

The rules it checks are Daimon's
[door contract](https://github.com/pymc-labs/daimon/blob/main/packages/testing/daimon/testing/door_fixtures/CONTRACT.md).
Install the package from the Daimon repository, at one commit you choose:

```bash
pip install "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"
```

## What it checks

- **The token, on every MCP request.** Its exact header, the key by its `kid`, with two keys held
  during a rotation. The exact claims of its route, the issuer, your server's name and your
  workspace, and a lifetime of more than 0 and at most 120 seconds. Each token id is accepted
  once. Only a tool call's token signs a document's hash.
- **The audience document, on every tool call.** The exact string the token signed, read
  strictly as audience document version 2, for your server. A document that breaks the
  contract in any way is refused before your tool runs. Email and identifier acceptance use
  Unicode 16.0.0 on every supported Python.
- **Who may do what, where.** Each kind of caller gets only the operations and places the
  contract allows it, and names a person only where the contract says.
- **The operation.** A read runs only a tool you list as a read. A write runs only when it was
  approved for exactly this call, on a card a person pressed or by Daimon without one. It then
  runs on the approved arguments, never on the call's own. A write you list as needing a person runs
  only on a card.
- **The erasure request**, with `door.erasure` alone. Its token, its body and its operation must
  agree.

## Use it

```python
from daimon_door import Door, Refused

door = Door(
    "tools", public_key_text, workspace="discord:<guild id>", spent=spent_ids,
    tools=(("search_notes", "read"), ("add_note", "write"),
           ("publish_note", "needs_a_person")),
)

# On the MCP route
identity = await door.token(authorization, method)
if method == "tools/call":
    call = door.call(identity, params)
    result = TOOLS[call.tool](call.document, call.arguments)

# In the separate erasure handler
erasure = await door.erasure(authorization, body)
```

`public_key_text` is Daimon's public key: the whole output of `daimon mcp identity-public-key`,
its PEM block, or its JWK object without its label. During rotation, give both keys as whole
outputs or PEM blocks, in any mix (or as one JSON list of JWKs). Only whitespace may surround
them; a printed JWK and PEM block must name the same key.

The server name must be a nonempty Unicode 16.0.0 identifier. `workspace` is the one chat
workspace your server serves. In `tools`, declare each tool once:
`read` changes nothing, `write` may change something, and `needs_a_person` requires approval of
the exact write. A routine's or saved allow's approval is refused for that kind (`needs_a_card`).
`file_edit` changes one file a person allowed for a while. An undeclared tool is refused.
Give Daimon the same classifications.

Supply a plain tuple of plain two-member tuples, each with a nonempty plain string name without
control characters (`U+0000`–`U+001F`, `U+007F`–`U+009F`) and one of those four plain string
kinds. `()` is allowed. Other shapes and duplicate names are
refused when the door is built.

Call `door.token` on every MCP request, including initialization, notifications and tool
listings. Pass the JSON-RPC method exactly as received, or `""` if you cannot read one. The
method must be a plain string. Only `tools/call` permits a document hash.

For each `tools/call`, pass that request's returned identity and parameters to `door.call`. Run
the tool named by `call.tool` on `call.document` and `call.arguments`. A write runs on the
approved arguments, even when the caller supplied different ones; `call.signed_arguments` is
the exact string they were approved as.

If your tool runs somewhere apart from where you called `door.call`, keep the `Call` for the
request and set `checked = door.recheck(call, tool)` right before the tool runs, before it takes a
key or calls another service. Run `checked.arguments`; a write's arguments were freshly parsed
from the signed string. The check refuses any tool but the one the call named.

In your erasure handler, call `door.erasure` alone with the credential and the original body
bytes.

Each check raises `Refused`. Its `code` says why and never changes, so key your own messages by
it. Its `stage` says how to answer:

| `stage` | Codes | Answer |
| --- | --- | --- |
| `door` | `unknown_key`, `bad_token`, `expired`, `lives_too_long`, `other_route`, `other_workspace`, `already_used`, `erasure_body_differs`, `erasure_malformed` | HTTP 401; nothing runs |
| `document` | `bad_call`, `no_document`, `document_not_string`, `document_not_signed`, `unknown_version`, `document_unreadable`, `other_server`, `place_unreadable`, `unknown_tool`, `wrong_operation` | an error result; the tool does not run |
| `approval` | `needs_a_card`, `different_call`, `other_file`, `grant_ended` | an error result that says nothing changed |

`place_unreadable` also carries `retryable`: whether trying again may help.

The
[plain](https://github.com/pymc-labs/daimon/blob/main/docs/examples/signed_server.py) and
[FastMCP](https://github.com/pymc-labs/daimon/blob/main/docs/examples/fastmcp_server.py)
examples limit the body to 1,000,000 bytes before checking the token. The plain example reads
no more than that. The FastMCP example checks the bytes it has received after each chunk, so an
oversized chunk is received before it is refused. They stop on an oversized upload or a
disconnect. If your framework needs the body to find the method, bound the read,
check the token before dispatch and pass the accepted bytes to the framework unchanged.

`request_method(body)` reads the method from the body bytes exactly as written (`""` when the
body names none), and whether its `params._meta` is an explicit null.

For FastMCP, copy `behind_the_door` together with its HTTP middleware, bearer verifier and tool
middleware. Pass a plain tuple of `(Tool, ToolKind)` pairs. Each tool's `readOnlyHint` must agree
with its kind. A missing hint or a tool marked both read-only and destructive stops construction.
The middleware works in this order:

1. Your `TokenVerifier`'s `get_middleware()` returns the body limit and the method reader (one
   middleware in the example, `RequestMethod`), then `*super().get_middleware()`.
2. The body limit counts the bytes as they arrive. Past the limit it answers HTTP 413, before
   any token is checked.
3. The method reader passes the bounded body to `request_method` and keeps the method and the
   null `_meta` fact for this request only, clearing the method in `finally`.
4. FastMCP takes one `Bearer ` off the header before your verifier sees it, so the verifier puts
   one back. It calls `door.token` with the method on every request.
5. FastMCP is handed the accepted body bytes once, unchanged, and then whatever the client sends
   next. A client that leaves during the upload gets no answer.
6. The tool middleware calls `door.call` before the tool runs, with `"_meta": None` when the
   request sent a null `_meta`. The tool runs on `call.arguments`, and the checked document is
   cleared in `finally`.

A body limit passed only to `http_app` comes too late for this read: FastMCP adds that
middleware after its bearer check.

## What your server decides

- **What a Space opens.** Only a `Placed` place opens anything: read `call.document.place.spaces`.
  Each Space carries its `settings` block for your server. The package checks only that it is
  strict JSON: what the keys mean and open, and whether their values are valid, is yours. Spaces off (`Off`) and a call Daimon could not place (`Unplaced`) open no Space and no
  history.
- **Which history it reads.** `place.history` lists the whole rooms, the threads Daimon shut
  (`closed_threads`) and the threads it opened (`open_threads`). Every thread needs a known,
  authorized parent in the same workspace. An explicit opening establishes a public thread
  unless your copy contradicts it. Other threads need `"public_only"` and positive public type
  and parent evidence from your copy. Explicit closure, private or conflicting evidence closes
  either kind. Apply the same rule to `place.own.history`.
- **How the call came in.** `call.document.caller` is a person asking in chat (`LiveCaller`),
  their own client (`PersonalCaller`), a routine, timer or workflow that may act
  (`UnattendedCaller`), one that only reads (`ObserverCaller`), or an origin Daimon cannot verify
  (`AgentCaller`). Each has `entry` and `attended`. Only some name a person: a routine in a room
  names nobody. An `ObserverCaller` with `entry="handle"` names nobody and is never private.
  A personal result needs a verified person and their private place; an unattended private
  write is only a verified sole-reader destination.
- **Who asked.** `person.account` is the one id to key a person's saved data by. `person.email` is their
  company email address, only when Daimon's identity import tied it to the account
  (`person.email_how` is then `"imported"`). Only then may a tool act as this person in another
  service, and your own checks of that service still apply. When both are `None`, refuse what
  needs the person's own account elsewhere and run the rest. `person.github_id` is reserved;
  the first private-service signer sends `None`.
- **How a write was approved.** `call.document.operation` is a `CardWrite` (a person pressed a
  card, or their own app confirmed exactly this change), a `GateOff` (Daimon let it run without
  asking, `by` saying why: `operator`, `rule`, `admin` or `routine`) or a `FileGrantWrite` (one
  edit of a file the person allowed). The package has already checked that it fits the tool.
- **Which changes a person's own client may make.** Name them in `Door(personal_writes=...)`. The
  default is none.
- **What only staff may see in a shared room.** `place.all_readers_internal` is `True` only in
  a room of a Space attached to your server where Daimon found that every reader is staff. Keep
  data meant only for staff in shared rooms behind it. `False` closes only that data, and `True`
  opens nothing by itself. A private place always carries `False`: what the person may see there
  follows your separate rules for private answers, never this flag.
  `place.reader_emails` is reserved: Daimon sends `None`, and it grants nothing.
- **What the asker could see privately.** In a shared room, `place.own` may hold the Spaces and
  history the asker's own direct message would open. It opens nothing in the room's answer. Use
  it only to set `result._meta["daimon/withheld"] = True` when a matching item open to them
  privately was left out, without its title, link, count or source. An eligible live shared read
  may check private access for this comparison and release only that Boolean.
- **Whether private chat was searched.** On a private read, `place.private_coverage` is
  `"checked"`, or why not (`"unsupported"`, `"unlinked"`, `"stale"`, each with no chat history
  opened). Tell the person which, rather than an empty result.
- **What a write answers.** A receipt only, built with `write_result`. When you cannot tell
  whether a write went through, answer `outcome="unconfirmed"`. Otherwise say what the tool did
  with `effect`.

Everything the package returns is frozen, except a Space's `settings` and a call's `arguments`.
Those are plain JSON objects from that one call, so you can store a copy as it is.

`read_document` reads a document without its token, for your tests and never for a call.
`document_text` writes a document as the one exact string Daimon signs.

## Keep spent token ids

`door.token` and `door.erasure` use the same spent-id store. Keep each id through
`retain_until`, including that second. A token that passed verification stays spent if a later
document, approval or erasure-body check fails. `retain_until` is the first whole second at or
after the last moment the door accepts the token; after it, the token is refused as expired.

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

## What stays yours

The package checks what Daimon sends. Your company still builds and runs the rest:

- the wiring into your HTTP or MCP framework, such as the FastMCP example's `behind_the_door`;
- the shared table of spent token ids, its cleanup timer, and the swap of keys at a rotation;
- which tools only read and which write, given both to Daimon and to `Door`;
- what each Space's settings open, each tool's own argument checks, and receipt-only answers;
- erasure, if you take it: finding the person's rows, and answering a retry with its first
  counts.

## Versions

`daimon-door` has its own version, apart from Daimon's. `daimon-door` 0.5.0 reads audience
document version 2 only and refuses version 1, which 0.4.0 read. The document's `v` changes
only with the wire. A new operation keeps `v`: an older package refuses it as
`document_unreadable`, and nothing runs.

Pin one commit of the Daimon repository, with the install command above. Before you move the
pin, replay the examples against your server on the commit you move to.

## Test your server

The contract's examples are its test cases. Each is a request, with what a receiver must do with
it: the tool it runs and its arguments, or the stage and code it is refused with. They sit beside
the contract in
[`door_fixtures`](https://github.com/pymc-labs/daimon/tree/main/packages/testing/daimon/testing/door_fixtures),
signed with a key for tests only. Replay them against your own server.
