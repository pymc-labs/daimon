# The door package

`daimon-door` checks signed requests to an MCP server. Your server supplies its tools and
the rule for what each Space opens. The package depends on PyJWT.

Daimon signs audience document version 2 today. The package also reads version 3, which Daimon
does not send yet. [Test with the contract's examples](#test-your-server).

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
  strictly as audience document version 2, or 3 for a contained step, for your server. A document that breaks the
  contract in any way is refused before your tool runs. Email and identifier acceptance use
  Unicode 16.0.0 on every supported Python.
- **Who may do what, where.** Each kind of caller gets only the operations and places the
  contract allows it, and names a person only where the contract says.
- **The operation.** A read runs only on a declared read tool. A write needs approval for this
  call, by a person on a card or by Daimon. It uses approved arguments, never the caller's. A
  `needs_a_person` tool runs only on a card. `OwnerRead` is an unattended routine's read for its
  person in their private place, after Daimon verifies the job can only read and report to that
  person. Treat it as `Read` unless your tool widens that read.
- **A contained workflow step.** `Door(..., step_tools=(("read_note", "read"),))` declares a tool
  for such steps alone, outside `tools`. `door.step_question` checks Daimon's question about a lost
  outcome. Section 11 of the contract says what to record.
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

Choose a nonempty Unicode 16.0.0 server identifier and the chat `workspace` your server serves.
Declare the same tool kinds in Daimon and `Door`. A `read` changes nothing. A `write` may change
something. `needs_a_person` requires exact approval and refuses routine or saved approvals
(`needs_a_card`). `file_edit` changes one file the person allowed. Undeclared tools are refused.

Pass `tools` as a plain tuple of plain `(name, kind)` tuples. Use plain strings and nonempty
names without `U+0000`–`U+001F` or `U+007F`–`U+009F`. The constructor accepts `()` and refuses
duplicate names or invalid shapes. Daimon refuses tools called `call_tool` or `unlisted_tool`.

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
| `door` | `unknown_key`, `bad_token`, `expired`, `lives_too_long`, `other_route`, `other_workspace`, `already_used`, `erasure_body_differs`, `erasure_malformed`, `question_malformed` | HTTP 401; nothing runs |
| `document` | `bad_call`, `no_document`, `document_not_string`, `document_not_signed`, `unknown_version`, `document_unreadable`, `other_server`, `place_unreadable`, `unknown_tool`, `wrong_operation`, `needs_step`, `not_for_steps` | an error result; the tool does not run |
| `approval` | `needs_a_card`, `different_call`, `other_file`, `grant_ended` | an error result that says nothing changed |

`place_unreadable` also carries `retryable`: whether trying again may help.

The
[plain](https://github.com/pymc-labs/daimon/blob/main/docs/examples/signed_server.py) and
[FastMCP](https://github.com/pymc-labs/daimon/blob/main/docs/examples/fastmcp_server.py)
examples limit the body to 1,000,000 bytes before checking the token. The plain example reads
no more than that. The FastMCP example counts after each chunk, so one oversized chunk still
arrives. Both stop on an oversized upload or a disconnect. If your framework needs the body to find the method, bound the read,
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
  needs the person's own account elsewhere and run the rest. `person.github_id` is reserved
  and `None`.
- **How a write was approved.** The package checks `call.document.operation` against the tool
  kind. `CardWrite` records exact approval from a card or the person's app. `GateOff` records
  automatic approval by an `operator`, `rule`, `admin` or `routine`. `FileGrantWrite` covers an
  edit to the file the person allowed.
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
Those are plain JSON objects from that one call.

`read_document` reads a document without its token, for your tests and never for a call.
`document_text` writes a document as the one exact string Daimon signs.

## Keep spent token ids

`door.token`, `door.erasure` and `door.step_question` use the same spent-id store. Keep each id through
`retain_until`, including that second. A token that passed verification stays spent if a later
document, approval or body check fails. `retain_until` is the first whole second at or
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

`MemorySpentIds` is for tests only: it forgets every id when the process stops.

## What stays yours

Your company still builds and runs:

- the wiring into your HTTP or MCP framework, such as the FastMCP example's `behind_the_door`;
- the shared table of spent token ids, its cleanup timer, and the swap of keys at a rotation;
- which tools only read and which write, given both to Daimon and to `Door`;
- what each Space's settings open, each tool's own argument checks, and receipt-only answers;
- erasure, if you take it: finding the person's rows, and answering a retry with its first
  counts.

## Versions

`daimon-door` has its own release numbers. Version 0.9.0 reads audience document versions
2 and 3, and 0.5.0 to 0.8.0 version 2 only. Adding an operation keeps `v`. Older receivers refuse
unknown operations as `document_unreadable` before any tool runs.

Pin one commit, as above. Before you move the pin, replay the examples against your server on
the commit you move to.

## Test your server

The contract's examples are its test cases. Each is a request, with what a receiver must do with
it: the tool it runs and its arguments, or the stage and code it is refused with. They sit beside
the contract in
[`door_fixtures`](https://github.com/pymc-labs/daimon/tree/main/packages/testing/daimon/testing/door_fixtures),
signed with a key for tests only. Replay them against your own server.
