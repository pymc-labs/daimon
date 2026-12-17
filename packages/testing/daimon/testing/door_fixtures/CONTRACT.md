# The Daimon door: what an attached server receives, and what it must do

This is the contract between Daimon and an MCP server it calls with a signed identity. "Daimon"
means the relay inside the Daimon MCP service; "server" means the attached MCP server. It names
no company, no vendor and no data.

**What is implemented and what is planned.** Sections 1 to 9 are the receiving side: the wire,
audience document version 2, and what a server does with it. They say who does each part:

- **The package checks it.** The public Python package `daimon-door` (`packages/door` in the
  Daimon repository) makes the checks that are the same for every server: the token, the
  document, the operation, a write's approval and the erasure request's token and body. Its
  tests and the examples in this folder (section 9) replay these checks through it.
- **The server must do it.** Everything else is the server's own, and the package neither does
  it nor can tell whether it is done: calling the package on every request (`Door.token` on
  every MCP request, `Door.erasure` alone on an erasure request) and answering each refusal as
  sections 4 and 8 say, keeping spent token ids in one shared store, reading only the
  history the document lists, what a Space's settings open, what a tool does, never repeating a
  write, and finding, removing and remembering erased people. Each such rule below says "the
  server".

Section 10 is planned: Daimon's own side of the door. **Daimon does not sign version 2 yet.**
The tokens it signs today carry no `kid` and no audience document, so a server running this
package refuses them.

**When version 2 is frozen.** Version 2 is frozen at its first independent deployment or its
first supported release, whichever comes first. Before that, it may be revised in place, and
only with a written change to this file and its examples in the same change as the code, with
both builds (Daimon's and the receiver's) checked against the revision. After that, any change
is a new version.

Where this text and the package differ on a check the package makes, that is a bug in one of
them.

## 1. A server behind the door

A server has one registered name (Daimon's entry for it, the token's `aud` and the document's
`server`), serves one chat workspace (`<platform>:<id>`, the token's `ws`), holds Daimon's
public keys, and lists each of its tools as a read (it changes nothing) or a write. With the
package:

```python
door = Door("acme-records", public_keys, workspace="discord:<guild id>",
            spent=spent_ids, reads={"records_search"}, writes={"records_add"})

# On the MCP route
identity = await door.token(authorization, method)
if method == "tools/call":
    call = door.call(identity, params)
    result = run(call.tool, call.document, call.arguments)

# In the separate erasure handler
erasure = await door.erasure(authorization, body)
```

The HTTP route determines which check the server calls. On the MCP route, pass the identity
returned by `Door.token` for this request to `Door.call`. Never construct an identity for a
request or reuse one from another request. On the erasure route, call `Door.erasure` alone.

`call.document` is the verified document and `call.arguments` what the tool runs on. Each
method raises `Refused` with a stable `code`, a `stage` that says how to answer (section 4) and,
for an unreadable place, `retryable`. The server must make these calls on these routes, and run
a tool only on a `Call` the package returned.

## 2. The token

An EdDSA JWT in `Authorization: Bearer ...` on every HTTP request Daimon makes to the server.
The server must call `Door.token` on EVERY MCP request, `initialize`,
`notifications/initialized` and `tools/list` included, never only on `tools/call`. On the
erasure route it calls `Door.erasure` alone (section 8), never `Door.token`: each refuses the
other route's token (`other_route`).

`Door.token` takes the credential and the request's JSON-RPC method. The method is a required
plain Python string. Pass `""` when the envelope supplies no readable method. `None` and other
values that are not plain strings are refused with `bad_token` before the token id is spent.
Every method value belongs to the MCP route.

Only the exact string `tools/call` permits an `aud_sha` claim. The package compares the method
as received, including case and whitespace. A token carrying `aud_sha` on any other method is
refused with `bad_token` before its id is spent. A tool call whose token lacks `aud_sha` is
refused by `Door.call` with `no_document`.

**Header.** Exactly `{"alg":"EdDSA","typ":"JWT","kid":<key id>}`, read as strict JSON: another
`alg` or `typ`, another field, or a `kid` that is not a string refuses the token (`bad_token`).
`kid` is the first 16 characters of the base64url SHA-256 of the signing key's 32 raw public
bytes, so both sides derive it from the key. A token whose `kid` the server does not hold, or
that has none, is refused (`unknown_key`). The signature is checked as EdDSA only. To rotate
without downtime the server holds the old and the new public key at once, then drops the old
one; its tokens are then refused. The package accepts a bare token or one `Bearer` prefix
followed by one or more ASCII spaces. The scheme is case-insensitive. The token consists of
three nonempty, unpadded base64url strings, each in its canonical encoding.

**Claims.** The claims are an exact set for each route: a claim missing, or one outside the
set, refuses the token. Claims are read as strict JSON (section 3).

| Route | Claims |
|---|---|
| MCP (`/mcp`) | `iss`, `aud`, `iat`, `exp`, `jti`, `ws`, and `aud_sha` on a `tools/call` |
| Erasure (section 8) | `iss`, `aud`, `iat`, `exp`, `jti`, `purpose: "erasure"`, `op`, `body_sha` |

- `iss` is Daimon's issuer name and `aud` the server's registered name, each compared whole.
- `iat` and `exp` are whole seconds (JSON integers). A token is accepted from 5 seconds before
  `iat` to 5 seconds after `exp`, and lives more than 0 and at most 120 seconds
  (`0 < exp - iat <= 120`). `nbf` is not a claim of the door.
- `jti` is a non-empty string. Both routes accept each nonempty token id once. The package
  spends the id after all token checks succeed and keeps it through `exp + 5`, inclusive. A
  subsequent refusal of the call or erasure body leaves the id spent. The store is the server's
  (`daimon_door.SpentIds`, given `retain_until`): with more than one server process the spent
  ids live in one shared table, and the server removes expired rows by a bounded delete on a
  timer of its own, never inside a request.
- `ws` is the chat workspace the call comes from, and must be the one the server serves.
- `aud_sha` is the base64url (no padding) SHA-256 of the audience document's exact UTF-8 string,
  a string, never null, on a `tools/call` token only (above).
- The erasure route names no workspace: the erasure request is bound to a workspace only when
  Daimon sends it (section 10). A token is for one route: one with `purpose` is refused on the
  MCP route, and one without it on the erasure route.

## 3. The audience document, version 2

Daimon sends one document with every `tools/call`, as a string in
`params._meta["daimon/audience"]`. It is Daimon's decision about this call: who is calling, what
operation is authorized, and where the answer goes. The package reads it after checking that its
hash is the token's `aud_sha`, and only then (`Door.call`).

**The exact string.** The package hashes the string exactly as received, never a parse of it,
and never serializes it again. Daimon writes it once: keys sorted, separators `,` and `:` with no
spaces, UTF-8, no `NaN` or `Infinity`.

**Strict.** The document is one JSON object. Every key below is required, and no other key is
read anywhere: an unknown key is refused, not ignored. The one exception is a Space's
`settings`, an object whose contents are the server's own: the package checks only that it is
strict JSON, and the server must validate what its fields mean, their types and any identifiers
in them. A repeated key, `NaN`, `Infinity` and a number too large to be finite (`1e400`) are
refused anywhere, inside `settings` too; outside it, so are a value of the wrong JSON type and a
malformed identifier. Every string and object key must be encodable as UTF-8. The package refuses
a value its JSON reader cannot represent, including an integer beyond the interpreter's
conversion limit or nesting beyond the reader's limit. `v` must be exactly the integer 2;
anything else, or no `v`, is refused as an unknown version.

```
Document  = {"v": 2, "server": Identifier, "caller": Caller, "operation": Operation,
             "place": Place}
Caller    = {"kind": "live", "person": Person}
Person    = {"account": <canonical lowercase UUID>, "email": Email | null,
             "email_how": "imported" | null}
Operation = {"kind": "read"}
          | {"kind": "card_write", "id": Identifier, "op": <43-character base64url SHA-256>}
Place     = {"outcome": "off"}
          | {"outcome": "unreadable", "retryable": true | false}
          | {"outcome": "unplaced", "evidence": "established" | "missing"}
          | {"outcome": "placed", "kind": "private" | "space" | "outside",
             "room": Identifier | null, "thread": Identifier | null,
             "spaces": [{"name": Identifier, "settings": {...}}],
             "history": {"rooms": [Key], "closed_threads": [Key], "open_threads": [Key]},
             "all_readers_internal": true | false, "reader_emails": [Email] | null}
Key        = "<platform>:<workspace>:<id>", three non-empty parts
Identifier = a nonempty string of printable characters without whitespace
Email      = one "@" with 1 to 64 code points before it and 1 to 255 after it, by the fixed
             Unicode 16.0.0 rule below, never repaired when read
```

**Identifiers.** A printable character is a code point whose Unicode general category is
neither a separator (`Zs`, `Zl`, `Zp`) nor "other" (`Cc` control, `Cf` format, `Cs` surrogate,
`Co` private use, `Cn` unassigned), by the receiver's own Unicode data. So an Identifier holds no
whitespace of any kind, the space U+0020 included, and no control or format character.

**Email addresses.** An `Email` contains exactly one `@`, with 1 to 64 Unicode code points before
it and 1 to 255 after it. Every code point must have a Unicode 16.0.0 general category outside
`Z` and `C`, and Unicode 16.0.0 default lowercase mapping must leave the entire address
unchanged. Both sides use these fixed rules without trimming, normalization, locale-specific
mapping or repair.

Lengths count code points, never UTF-8 bytes or UTF-16 code units. Lowercasing leaves an address
unchanged exactly when no code point in it has a lowercase mapping other than itself. So `ℂ`
(U+2102), a capital with no lowercase mapping, is accepted, and the symbol `Ⓐ` (U+24B6), which
maps to `ⓐ`, is refused. Nothing else about an address is checked: the domain needs no dot and is
not converted to or from its ASCII form, and `"\u00e9mile@example.test"` and
`"e\u0301mile@example.test"` are two different addresses, both accepted.

In another language, take each code point's General_Category from Unicode 16.0.0's
`UnicodeData.txt` (a code point it lists neither alone nor inside a First/Last range is `Cn`),
and its lowercase mapping from that file's simple lowercase field together with the unconditional
entries of `SpecialCasing.txt`. The table below is the check. The package holds the permitted code
points as one table generated from Unicode 16.0.0, so it answers the same on every Python.

| `email`, in JSON string notation or by code point | Read? |
|---|---|
| `"\u00e9mile@example.test"` (`é` as one code point) | yes |
| `"e\u0301mile@example.test"` (`e` and a combining acute accent) | yes, a different address from the one above |
| `"\u2102@example.test"` (`ℂ`) | yes |
| U+2EBF0, an ideograph assigned in Unicode 15.1, then `@example.test` | yes |
| U+1FAE9, a symbol assigned in Unicode 16.0, then `@example.test` | yes |
| U+1D44E (`𝑎`) 64 times, then `@example.test`: 64 code points, 128 UTF-16 units and 256 UTF-8 bytes before `@` | yes |
| `ana@`, then U+00E9 255 times: 255 code points and 510 UTF-8 bytes after `@` | yes |
| `"\u00c9mile@example.test"` (`É`) | no: lowercasing changes it |
| `"\u24b6@example.test"` (`Ⓐ`) | no: lowercasing changes it |
| `"ana\u00a0@example.test"` (a no-break space, `Zs`) | no: category `Z` |
| `"ana\ue000@example.test"` (private use, `Co`) | no: category `C` |
| `"ana\u0378@example.test"` (unassigned in Unicode 16.0.0, `Cn`) | no: category `C` |
| U+00E9 65 times, then `@example.test` | no: 65 code points before `@` |
| `ana@`, then U+00E9 256 times | no: 256 code points after `@` |

**Impossible combinations are refused.** A `private` place with a room or a thread; a `space`
or `outside` place without a room; a thread equal to its room; an `outside` place with a Space;
two Spaces of one name; a Space named `*` (the whole workspace is never sent as a Space); a key
twice in a history list; a thread both closed and open; an `email` without its `email_how`, or
an `email_how` without its `email`; `all_readers_internal` true, or `reader_emails` a list,
anywhere but a `space` place with at least one Space; a `reader_emails` list that is empty, is
not sorted or names an address twice. A history list is a list, never null. Only a `placed`
place carries Spaces, history, `all_readers_internal` and `reader_emails`. A list is sorted by
Unicode code point, which is the order of the addresses' UTF-8 bytes.

**The caller.** `live` is a person in a live chat turn; `person.account` is Daimon's id for the
person, the one id to key the person's saved data, receipts and erasure by. Version 2 has no
other caller.

`person.email` is the person's verified company email address, and `person.email_how` the
evidence that ties it to this account. Version 2 has one kind of evidence, `imported`: Daimon's
identity import made the tie. It is the only evidence on which a server may act as this person
in another service. When Daimon has no such evidence it sends both as null, and it never sends
an address it did not verify. The package checks the address's spelling and its evidence; the
server must keep its own checks of the other service, such as the domains it serves and the
delegation and permissions it uses there.

**The operation.** `read` authorizes a tool the server lists as a read. `card_write`
authorizes a tool the server lists as a write, approved by a person on a card: `id` is the
card's and `op` binds it to exactly this call (section 5).

**The place**, and what is done with each. The package refuses an `unreadable` place; the rest
of the right-hand column is the server's to do, since what a Space or a history opens is the
server's own data:

| `outcome` | Meaning | Done with it |
|---|---|---|
| `off` | Spaces are off for this workspace. | The server runs the call with no Space and no history. The account is for attribution only. |
| `placed` | Daimon decided where the answer goes: a `private` conversation with the caller, a room of a Space (`space`), or a room `outside` every Space. | The server runs the call with exactly the `spaces` and `history` listed. A `space` place may list no Space. |
| `unplaced` | Daimon could not tie the call to a place: it `established` that there is none, or the facts that would place it are `missing` for now. | The server runs the call with nothing that depends on a place: no Space and no history. |
| `unreadable` | Daimon could not read the facts it decides with. | The package refuses the call before the tool (`place_unreadable`); `retryable` says whether trying again may help. |

**History**, the server's to apply: the package hands over the lists and reads no chat. `rooms`
lists the whole rooms whose history may show, and `open_threads` every thread whose history may
show: the list is complete. A thread in `closed_threads`, and a thread in neither list, stays
closed, whatever the server's own copy of the chat says about it (public, under a listed room,
or unknown). `closed_threads` names threads Daimon looked at and shut; it is never the only
thing that keeps a thread closed.

**Readers**, the server's to apply. `all_readers_internal` is true only in a named Space room
attached to this server, when Daimon has fresh, complete evidence of a nonempty set of human
viewers and every viewer holds an organization-internal role. Otherwise it is false. A server
may keep some of its data for rooms where every reader is staff: false closes only that data,
never the room's other shares, and true opens nothing by itself.

`reader_emails` is reserved. Daimon's first signer of version 2 will always send null, which
means it has no evidence about individual readers' addresses, and grants nothing. A list would
be the complete set of verified addresses of everyone who can read the answer, in a `space`
place with at least one Space: Daimon would never send a partial list, and one reader it cannot
verify would make the whole value null. Even then it would grant no right to act as any listed
person, and it would say nothing about who is staff. A server opens nothing because of it.

**Not in version 2.** Version 2 carries no list of the accounts that will read the answer
(`readers`), no grants of the caller's own beyond the place (`own`), no private coverage, no
caller but a live person, and no write without a card. The absence of `readers` grants no one
anything, and it does not say whether an answer is private to its caller: version 2 does not
specify that yet. Each of these is added, if at all, by a written change to this file.

## 4. The verification steps, on every `tools/call`

The package makes these checks, in this order, before the tool reads anything. The first that
fails decides the refusal. The server must answer each refusal as the table below says.

1. The token (section 2), for the method `tools/call` (`Door.token`). Refused: HTTP 401, stage
   `door`.
2. `params` is an object, `params.name` is a string and `params._meta`, when present, is an
   object. An explicit null `_meta` is refused (`bad_call`).
3. The token has an `aud_sha` (`no_document`); `_meta["daimon/audience"]` is a string
   (`document_not_string`) whose hash is `aud_sha` (`document_not_signed`).
4. The string is a version-2 document (`unknown_version`, `document_unreadable`) for this
   server (`other_server`).
5. The place is not `unreadable` (`place_unreadable`).
6. The tool is listed as a read or a write (`unknown_tool`).
7. The operation fits the tool: a `read` runs only a read (a write without a card:
   `needs_a_card`), and a `card_write` only a write (`wrong_operation`).
8. A read runs on its own arguments. Omitted or null arguments mean `{}`. The Python package
   accepts a mapping and returns an independent copy made of plain JSON values. Other arguments
   are refused (`bad_call`). A card write runs on its approved arguments alone (section 5).

| Stage | Codes | The server answers |
|---|---|---|
| `door` | `unknown_key`, `bad_token`, `expired`, `lives_too_long`, `other_route`, `other_workspace`, `already_used`, `erasure_body_differs`, `erasure_malformed` | HTTP 401, no data |
| `document` | `bad_call`, `no_document`, `document_not_string`, `document_not_signed`, `unknown_version`, `document_unreadable`, `other_server`, `place_unreadable`, `unknown_tool`, `wrong_operation` | an error result, no data; the tool does not run |
| `approval` | `needs_a_card`, `different_call` | an error result that says nothing changed |

The codes are stable. A refusal's `reason` is for logs and may change.

## 5. A card write and the arguments it runs on

For a write, Daimon sends the arguments the person approved as ONE exact string in
`params._meta["daimon/arguments"]`: compact JSON in member order, no spaces, UTF-8, `{}` when
there are none. The document's `op` binds the card to this server, this tool and this string:

```
op = base64url_no_padding( SHA-256( UTF-8 of "<server>\n<tool>\n<arguments string>" ) )
```

`<server>` is the document's `server`, `<tool>` is `params.name`, and `<arguments string>` the
`daimon/arguments` string exactly as received. The package (`Door.call`):

1. requires the string, hashes it as above and compares the result with `op` in constant time;
2. parses it as strict JSON (section 3: no repeated key, no `NaN`, `Infinity` or number too
   large to be finite) and requires one object;
3. returns the parsed string as `call.arguments`. The server must RUN THE TOOL ON IT: whatever
   `params.arguments` held is replaced by it before the tool's schema is checked. Nothing is
   compared between two copies of the arguments, so no language's number rules can disagree. A
   receiver written without the package whose parser loses big integers parses with a type
   that keeps them.

Any failure is `different_call`, and nothing runs. A read is not touched: it runs on
`params.arguments` and needs no string.

## 6. A write's answer

The server writes a write's answer: a receipt only (ids, a status, an echo of the caller's own
arguments), never data read from storage. The package does not check it;
`daimon_door.write_result` makes one:

- done: `isError: false`, and `_meta: {"daimon/link": <url>}` when there is an address to open;
- failed: `isError: true`, no link;
- `unconfirmed`, when the write was sent and its outcome is not known: `isError: true` with
  `_meta: {"daimon/outcome": "unconfirmed"}`. Daimon is meant to show this as "Couldn't
  confirm" and never send the same write again by itself (section 10).

The server must make a write safe to run once and must not repeat it by a retry of its own;
the package does not see retries.

## 7. What a server must NOT assume

Each of these is the server's to keep; the package's checks are those of section 4.

- That Spaces is on, or that a call is placed. `off` and `unplaced` are normal; serve only what
  needs no place.
- That an `unplaced` call is private to its caller. It has no place, so it grants nothing that
  depends on one.
- That the document is Daimon's because it is well-formed. Only the `aud_sha` match makes it so.
- That a document made for one call fits another: `op` covers server, tool and arguments.
- That `params.arguments` of a write is what runs. The signed string replaces it (section 5).
- That `settings` is for the whole call. It is the block of one Space; read the Space list.
- That a tool may run because the token verified. The document, the place and the operation are
  checked on every call (section 4).
- That a missing `readers` means anything. Version 2 has none (section 3).
- That the email is a key. `person.account` is the one permanent key for saved data, receipts
  and erasure; an address can change. An erasure request also lists emails and chat ids, but
  only to find rows stored under them (section 8), never as a key to keep data by.
- That a call without an email is refused. Null means Daimon could not verify an address: a
  tool that acts as the person in another service refuses, and the other tools run.
- That `all_readers_internal` false closes the room, or that true opens anything. False
  closes only what the server keeps for rooms where every reader is staff.
- That `reader_emails` grants anything. It is reserved, and Daimon sends null (section 3).
- That an unknown `v` or an unknown field may be guessed at: both are refused.

## 8. The erasure request

`POST <origin of the server's url>/daimon/v1/erasure`, with a token for the erasure route
(section 2): `op` is `preview` or `erase` and `body_sha` the base64url SHA-256 of the exact body
bytes.

The server passes the credential and the exact request body as bytes to `Door.erasure`. The
package verifies and spends the erasure token, compares `body_sha` with the digest of those
bytes, reads the body as strict UTF-8 JSON and checks that its operation agrees with the token.
A different body gives `erasure_body_differs`. A malformed request or a different operation
gives `erasure_malformed`. Both are HTTP 401. The body:

```json
{"v":1,"op":"preview","request_id":"<uuid>",
 "person":{"account_id":"...","chat_users":[{"platform":"discord","workspace":"discord:<guild>","user_id":"..."}],
           "emails":["a@b.c"],"github_ids":["456"]}}
```

Version 1 requires a `person` object and a nonblank string `request_id`. The account id is
optional. An absent or null collection of chat users, emails or GitHub ids means an empty
collection. The package reads the fields shown here and ignores additional body fields. Each
chat user has a `platform` and a `user_id` and may have a `workspace`, and every id is a string.

Everything after that is the server's, and the package neither does it nor checks it: it does
not remember requests, and it does not see the answer. The server finds the person's rows, counts
and removes them. `account_id` is the same permanent id as the document's `person.account`, the
key the server keeps the person's data by. `chat_users` and `emails` are not keys: they locate
rows the server holds under those identifiers rather than under the account, such as rows
stored before the account was known. The server then answers
`200 {"v":1,"op":"erase","erased":true,"counts":{"records":12}}`: `counts` is up to 64 kinds the
server names, each a non-negative integer. A preview answers `"erased": false` with what an
erase would remove, removes nothing and is never remembered. The server remembers each erase by
its `request_id`: a retry of the same erase, even with a fresh token, answers the first
attempt's counts, and a new request for a person already erased answers `erased: true` with
every count 0.

## 9. The examples

The JSON files beside this one are requests a receiver can be sent, each with the outcome the
contract gives it, and every refusal code is shown by at least one. All but two are written by
`packages/door/tests/write_examples.py`, by hand, from this text: it imports nothing from the
package, so replaying them tests the package's checks against the contract. A receiver in another
language can replay the same files.

They are for a made-up server `acme-records`, whose read is `records_search` and whose write is
`records_add`. Each file gives the public key, issuer, server name, the time to verify at
(`verify_at`), the token, the path, the request body and `expected`; a tool call's file also
gives the workspace (`chat:workspace-1`) and the tools:

- a call that runs: `"outcome": "ran"`, the `tool`, the `arguments` it runs on, and the
  `reading`, the whole document as the receiver reads it, flat: the caller's `email` and
  `email_how` included, and for a `placed` place `all_readers_internal` and `reader_emails`;
- a refused request: `"outcome": "refused"`, its `stage`, `code` and `retryable`; it runs
  nothing (`"tools_run": 0`). `sent_twice` means the same request is sent twice and the second
  is refused.

`room-search`, `staff-room-search` and `write-card` come from a person whose company email
Daimon imported; in the other calls that run, Daimon has no verified address, so both email
fields are null. `staff-room-search` is a room where every reader is staff, `room-search` a room
where they are not all staff, and `space-room-without-a-space` a room of a Space that attaches
no server, where `all_readers_internal` is false whoever reads it. `reader-emails-reserved` is a
reserved reader list read as given, which Daimon's first signer will never send. Every
address is at `example.test`, a name reserved for tests.

Every example that runs is also refused when its token is sent again. `erasure-preview.json`
and `erasure-erase.json`, the two accepted erasure requests, are kept from the earlier examples
(not written by `write_examples.py`) and read as their body says; they name no workspace and no
tools.

The signing key is FOR TESTS ONLY: it is derived from a public phrase in `write_examples.py`,
so anyone can sign with it.

The four files in `card/` are examples of Daimon's planned approval cards and refusals
(section 10), frozen until they are replaced by tests of the cards themselves.

`SHA256SUMS` freezes this file, the two kept erasure requests and the four cards: each changes
only with a written revision of this contract, its checksum updated in the same change.

## 10. Planned: Daimon's side

None of this is in Daimon yet. Each item lands with a written change to this file.

- **Signing version 2.** Daimon builds the document from its own decision about the call, signs
  it with a `kid`, `ws` and `aud_sha`, and sends `daimon/audience` and, for a write,
  `daimon/arguments`. It sends the caller's email only with imported evidence, and works out
  `all_readers_internal` from the room's readers and their roles. The examples are then
  regenerated from Daimon's own sender as well.
- **The entry.** Daimon's settings for a door server: its registered name, its one workspace,
  its tools as reads and writes (checked against the server's `readOnlyHint`), and whether it
  takes erasure requests. Operator commands to prepare, check and list them.
- **Approval cards.** The card a person presses for a write, its limits and plain words, and the
  refusals before any card (`card/`).
- **Answers.** Reading `daimon/outcome` and `daimon/link` on a write's answer; a check before a
  read's answer is released; a signal for an answer that left something out.
- **More callers and operations.** Routines, workflows, watches and continuations, a person's
  own client, writes that run without a card, and whether some writes need a person. A routine
  with no destination will be unplaced (`established`), never private.
- **More of the document.** The caller's own grants (`own`), the accounts that will read the
  answer (`readers`) and private coverage, none of them specified yet.
- **Every reader's email.** Whether Daimon collects and sends the verified addresses of everyone
  who can read an answer is not decided. Its form is reserved as `reader_emails` (section 3);
  until then Daimon sends null.
- **Sending erasure requests**, their retries, and binding them to a workspace.
