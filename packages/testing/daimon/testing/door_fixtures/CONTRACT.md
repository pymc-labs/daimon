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

Section 11 is the receiving side of document version 3, for a contained workflow step. The
package reads it, and **Daimon does not send version 3 yet**. A server that declares no tool for
such steps never receives one.

Section 10 is the plan for Daimon's own side of the door. **Daimon signs version 2 today**, for a
server whose entry declares `door`.

**When version 2 is frozen.** Version 2 is frozen at its first independent deployment or its
first supported release, whichever comes first. Before that, it may be revised in place, and
only with a written change to this file and its examples in the same change as the code, with
both builds (Daimon's and the receiver's) checked against the revision. After that, any change
is a new version, except a new operation: it keeps `v`, because an older reader refuses an
operation it does not know (`document_unreadable`) and runs nothing.

Where this text and the package differ on a check the package makes, that is a bug in one of
them.

## 1. A server behind the door

A server has one registered name (Daimon's entry for it, the token's `aud` and the document's
`server`), serves one chat workspace (`<platform>:<id>`, the token's `ws`), holds Daimon's
public keys, and declares each tool once as `read` (it changes nothing), `write`, or
`needs_a_person` (a write that needs approval of the exact call), or `file_edit` (a
change inside one file, under a permission the person gave for that file). `personal_writes` names
the changes a person's own client may make here. It is empty unless the server says otherwise.
A `file_edit` tool may access only the file named in the signed `file` argument. No other
argument may let it reach another file.
With the package:

```python
door = Door("acme-records", public_keys, workspace="discord:<guild id>",
            spent=spent_ids, tools=(("records_search", "read"),
                                    ("records_add", "write"),
                                    ("records_share", "needs_a_person")))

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

The server name must be a nonempty Unicode 16.0.0 identifier. `tools` is a required plain tuple
of plain two-member tuples. Each pair has a nonempty plain string name without control
characters (`U+0000`–`U+001F`, `U+007F`–`U+009F`) and one plain string kind: `read`, `write`,
`needs_a_person`, or `file_edit`. Empty registration is allowed. Duplicate names and other shapes raise
`ValueError` before serving. The door reads the declarations once into its own immutable table,
so later changes to the caller's objects
do not change it. The server owns its policy and must declare the right kind for each tool.
The door catches ordinary construction mistakes and checks untrusted requests. Deliberate
mislabeling, code acting against the server from inside its Python process, tampering with the
constructed door, and interference during construction are outside that guarantee.

`call.document` is the verified document and `call.arguments` what the tool runs on. Each
method raises `Refused` with a stable `code`, a `stage` that says how to answer (section 4) and,
for an unreadable place, `retryable`. The server must make these calls on these routes, and run
a tool only on a `Call` the package returned. A server that runs the tool apart from where it
called `Door.call` uses the `Call` returned by `door.recheck(call, tool)` right before the tool
runs (section 4).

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
| Step outcome (section 11) | `iss`, `aud`, `iat`, `exp`, `jti`, `ws`, `purpose: "step_outcome"`, `body_sha` |

- `iss` is Daimon's issuer name and `aud` the server's registered name, each compared whole.
- `iat` and `exp` are whole seconds (JSON integers). A token is accepted from 5 seconds before
  `iat` to 5 seconds after `exp`, and lives more than 0 and at most 120 seconds
  (`0 < exp - iat <= 120`). `nbf` is not a claim of the door.
- `jti` is a non-empty string. Every route accepts each nonempty token id once. The package
  spends the id after all token checks succeed and keeps it through `exp + 5`, inclusive. A
  subsequent refusal of the call or the request body leaves the id spent. The store is the server's
  (`daimon_door.SpentIds`, given `retain_until`): with more than one server process the spent
  ids live in one shared table, and the server removes expired rows by a bounded delete on a
  timer of its own, never inside a request.
- `ws` is the chat workspace the call comes from, and must be the one the server serves.
- `aud_sha` is the base64url (no padding) SHA-256 of the audience document's exact UTF-8 string,
  a string, never null, on a `tools/call` token only (above).
- The erasure route names no workspace: the erasure request is bound to a workspace only when
  Daimon sends it (section 10). A token is for one route: one with `purpose` is refused on the
  MCP route, and the erasure and step-outcome routes each take only their own `purpose`.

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
conversion limit or nesting beyond the reader's limit. `v` must be exactly the integer 2,
or 3 for the document of section 11; anything else, or no `v`, is refused as an unknown version.

```
Document  = {"v": 2, "server": Identifier, "caller": Caller, "operation": Operation,
             "place": Place}
Caller    = {"kind": "live", "person": Person}
          | {"kind": "personal", "person": Person}
          | {"kind": "unattended", "entry": "routine" | "turn" | "run", "person": Person | null}
          | {"kind": "observer", "entry": "turn" | "handle" | "run", "person": Person | null}
          | {"kind": "agent"}
Person    = {"account": <canonical lowercase UUID>, "email": Email | null,
             "email_how": "imported" | null, "github_id": GitHubId | null}
Operation = {"kind": "read"}
          | {"kind": "owner_read"}
          | {"kind": "card_write", "id": Identifier, "op": Digest}
          | {"kind": "gate_off", "by": "operator" | "rule" | "admin" | "routine", "op": Digest}
          | {"kind": "file_grant", "id": Identifier, "op": Digest, "file": FileId, "until": Time}
Place     = {"outcome": "off"}
          | {"outcome": "unreadable", "retryable": true | false}
          | {"outcome": "unplaced", "evidence": "established" | "missing"}
          | {"outcome": "placed", "kind": "private" | "space" | "outside",
             "room": Identifier | null, "thread": Identifier | null, "policy_rev": Revision,
             "spaces": [Space], "history": History,
             "all_readers_internal": true | false, "reader_emails": [Email] | null,
             "own": {"spaces": [Space], "history": History} | null,
             "private_coverage": "checked" | "unsupported" | "unlinked" | "stale" | null}
Space     = {"name": Identifier, "standing": "member" | "guest", "settings": {...}}
History   = {"rooms": [Key], "closed_threads": [Key], "open_threads": [Key],
             "unlisted_threads": "closed" | "public_only"}
Key        = "<platform>:<workspace>:<id>", three nonempty Identifier parts separated by
             exactly two ASCII colons
Identifier = a nonempty string of code points outside Unicode 16.0.0 categories Z and C
Digest     = 43 base64url characters at document reading; the exact computed digest at approval
FileId     = 1 to 128 of A to Z, a to z, 0 to 9, `_` and `-`
Time       = a JSON integer from 1, Unix seconds, never a boolean, a float or a string
Revision   = a JSON integer from 0, never a boolean, a float or a string
GitHubId   = ASCII decimal digits of an integer from 1 to 9223372036854775807, no sign,
             leading zero or whitespace, as a string
Email      = one "@" with 1 to 64 code points before it and 1 to 255 after it, by the fixed
             Unicode 16.0.0 rule below, never repaired when read
```

**Identifiers.** Every code point uses Unicode 16.0.0's general category. Categories `Z` and
`C` are excluded; uppercase letters and punctuation are allowed. Preserve the string exactly:
do not trim, normalize, case-map or repair it. Compare by exact code-point sequence. This rule
applies to the server, room, thread, Space names in both scopes, all three history lists in both
scopes, and a card write's id. A Space named `*` remains forbidden.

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
entries of `SpecialCasing.txt`. The table below is the check. The package holds the email and
identifier sets in one generated Unicode 16.0.0 module, so it answers the same on every Python.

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
two Spaces of one name, in the place or in `own`; a Space named `*` (the whole workspace is never
sent as a Space); a key twice in a history list; a thread both closed and open; an `email`
without its `email_how`, or an `email_how` without its `email`; `all_readers_internal` true, or
`reader_emails` a list, anywhere but a `space` place with at least one Space; a `reader_emails`
list that is empty, is not sorted or names an address twice. A history list is a list, never
null. Only a `placed` place carries a revision, Spaces, history, `all_readers_internal`,
`reader_emails`, `own` and `private_coverage`. Only `reader_emails` is sorted by Unicode code
point, the order of the addresses' UTF-8 bytes. Space and history lists keep their order. Space
names are unique within each scope independently; the same Space may occur in both. The
combinations of caller, operation and place, and the rules of `own` and `private_coverage`, are
below.

**The caller.** Each caller is what Daimon verified about how this call came in. It sends no
`entry` or `attended` for a caller that does not need one: each is derived (the package's caller
records have both).

| `kind` | Who | `entry` | Person | Operations | Place |
|---|---|---|---|---|---|
| `live` | A verified person asking now, in a chat, direct message or the web app, who can answer a card. | `turn`, derived; attended | required | `read`, `card_write`, `gate_off` by `operator`, `rule` or `admin`, `file_grant` | any; a `file_grant` only in a `private` place |
| `personal` | The person's own client, with their own key or sign-in. A credential held to a room is an `observer` instead. | `handle`, derived | required | `read`, `card_write`, `file_grant` | `off`, `unplaced`, `unreadable`, or a `private` place; a write only in a `private` place |
| `unattended` | A run that may act with nobody there: a `routine` (an acting watch starts one), a timer, scheduled wake or continuation (`turn`), a workflow action, agent step or approved proposal (`run`). | sent | see below | `read`, `owner_read`, `gate_off` by `routine` | any; `owner_read` only with a person in their `private` place, a `gate_off` only in a `placed` place |
| `observer` | A caller that only reads: a reporting watch (`turn`), a verified credential held to a room (`handle`), a workflow poll or test (`run`). | sent | see below; `handle` names nobody | `read` | `handle` is never private; other entries may use any place |
| `agent` | An origin Daimon cannot verify. Which agent it is changes nothing. | `unknown`, derived | none: the caller has no `person` key | `read` | `off`, `unplaced` or `unreadable`; never placed |

Only `live` is attended. An `unattended` caller, or an `observer` with `turn` or `run` entry,
names a person exactly on a `read` or `owner_read` in that person's own `private` place. Otherwise `person` is
null. An `observer/handle` names nobody and cannot be placed private: its place is its effective
room, in a Space or outside every Space. An unattended write in a `private` place names nobody;
its verified sole-reader destination does not grant a personal credential or source.

`person.account` is Daimon's id for the person, the one id to key the person's saved data,
receipts and erasure by. `person.email` is the person's verified company email address, and
`person.email_how` the evidence that ties it to this account. Version 2 has one kind of
evidence, `imported`: Daimon's identity import made the tie. It is the only evidence on which a
server may act as this person in another service. When Daimon has no such evidence it sends both
as null, and it never sends an address it did not verify. The package checks the address's
spelling and its evidence; the server must keep its own checks of the other service, such as the
domains it serves and the delegation and permissions it uses there.

`person.github_id` is reserved: the person's GitHub account number, for a receiving server Daimon
authorized to receive it. The first private-service signer sends null. It grants nothing. A
server already authorized to receive it may use an active, unambiguous account tie.

**The operation.** `read` and `owner_read` authorize a tool the server lists as a read. Only an
unattended `routine` with a person in their `private` place may carry `owner_read`; the server
may give that read its owner's scope. A tool that does not widen it treats it as `read`. A write is authorized in
one of three ways, each bound to exactly this call by `op` (section 5):

- `card_write`: the caller was authorized for exactly this write, `id` naming the approval. From
  a `live` caller: the person pressed a card Daimon showed. From a `personal` caller: the
  person's signed-in app sent exactly this change. Daimon did not see a person approve it,
  and `attended` is false. A server refuses these unless it lists the tool in `personal_writes`.
  Personal keys and sign-ins are one caller here, so a server can't tell them apart: Daimon signs
  a `personal` write only where the person's signed-in app sent that exact change, or allowed
  that file. Whether the app asked the person is not known.
- `file_grant`: the person let Daimon edit one file, `file`, until `until`, at most 1,800 seconds
  ahead. `id` names that permission and comes with every edit under it. Never treat it as used up.
  No person read these exact arguments. Only a `live` or `personal` caller in the person's own
  `private` place carries one.
- `gate_off`: Daimon let it run without asking anyone, and `by` says why: the operator's bypass
  (`operator`), a saved allow or full access an administrator gave the tool (`rule`), or the administrators' approvals switch (`admin`) for a
  `live` caller, or a routine's automatic approval (`routine`) for an `unattended` one.
  A saved allow includes Daimon's own built-in allow for `google_mail_draft` in the asker's
  private chat: the result is an unsent draft in the asker's own mailbox, and sending it is
  the person's approval.

A write declared with kind `needs_a_person` runs only on a card (section 4).

**The place**, and what is done with each. The package refuses an `unreadable` place; the rest
of the right-hand column is the server's to do, since what a Space or a history opens is the
server's own data:

| `outcome` | Meaning | Done with it |
|---|---|---|
| `off` | Spaces are off for this workspace. | The server runs the call with no Space and no history. The account is for attribution only. |
| `placed` | Daimon decided where the answer goes: a `private` destination with one verified reader (never a held room, a missing destination or an unknown audience), a room of a Space (`space`), or a room `outside` every Space. `policy_rev` is the revision of the Spaces policy it decided by. | The server runs the call with exactly the `spaces` and `history` listed. A `space` place may list no Space. |
| `unplaced` | Daimon could not tie the call to a place: it `established` that there is none, or the facts that would place it are `missing` for now. | The server runs the call with nothing that depends on a place: no Space and no history. |
| `unreadable` | Daimon could not read the facts it decides with. | The package refuses the call before the tool (`place_unreadable`); `retryable` says whether trying again may help. |

Each Space carries the asker's `standing` in it: `member`, or `guest` of one of its rooms.

**History**, the server's to apply: the package hands over the lists and reads no chat. For each
message the server would show, in this order:

1. Its room must be in `rooms`, in the same workspace, and pass the server's own exclusions.
2. A message of the whole room may show.
3. A thread in `closed_threads` stays closed.
4. Every thread needs an established authorized parent in `rooms`, in the same workspace. For a
   thread in `open_threads`, the signed opening establishes its public type unless the server's
   copy contradicts it. A private type or conflicting parent in the copy closes it.
5. Any other thread may show only when `unlisted_threads` is `public_only`, the server's own copy
   positively records a public thread and its matching authorized parent in this workspace.
   Missing copy type closes an unlisted thread.
6. Explicit closure, private evidence or conflicting evidence always closes a thread. Preserve
   exclusions for limited threads and parents, including ids absent from current metadata.

With `unlisted_threads` `closed`, every thread that neither list names stays closed, whatever the
server's copy says. Dates the tool is asked for, and the server's own limits, apply on their own.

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

**The comparison scope** (`own`). Only on a `live` caller's `read` in a `space` or `outside`
place may `own` be an object; it is null on other `placed` calls and absent from the other place
outcomes. It holds exactly `spaces` and `history`,
each checked as the place's are: what the asker's own direct message with Daimon would open, from
the same decision and revision. An `own` with no Space and no history says that comparison was
made and opens nothing; null says no comparison was made. It opens nothing in the room's answer.
The server may use it only to compare:

- work out the room's results and the private ones independently, with the same search terms,
  dates, source visibility and live access checks;
- return only what the room's place admits;
- set `result._meta["daimon/withheld"] = true` only when an actual matching item is open to the
  asker privately and was left out of the room's answer, and never return its title, identifier,
  snippet, count, link or source;
- treat a comparison that failed as no evidence, and never infer withholding from different Space
  names alone.

A personal result requires a verified person and their private place. An eligible live shared
read with `own` may independently check that person's private access for this comparison alone.
It releases only the withholding Boolean. Room runs, unattended writes and unverified agents
receive no personal authority.

**Private coverage** (`private_coverage`). Every `read` or `owner_read` in a `private` place
carries one value;
other `placed` calls carry null and the other place outcomes omit the field. It grants nothing;
it says what the server may tell the person
about their private chat history:

| Value | Daimon sends it when | The server says |
|---|---|---|
| `checked` | it decided the private chat scope from usable facts | what it searched, an empty result included |
| `unsupported` | the place the person asked from has no chat history (another chat platform) | where private history search works |
| `unlinked` | the person's account has no link to the chat platform | that chat history could not be checked, and why |
| `stale` | the private place is real, but usable chat facts are unavailable now | that history could not be checked now |

With `unsupported`, `unlinked` or `stale`, `history` has no key in any list and `unlisted_threads`
is `closed`. Other sources keep their own checks.

**Not in version 2.** Version 2 carries no list of the accounts that will read the answer
(`readers`), and no role list, workflow id or policy text. Its absence grants no one anything.
Each of these is added, if at all, by a written change to this file.

## 4. The verification steps, on every `tools/call`

The package makes these checks, in this order, before the tool reads anything. The first that
fails decides the refusal. The server must answer each refusal as the table below says.

1. The token (section 2), for the method `tools/call` (`Door.token`). Refused: HTTP 401, stage
   `door`.
2. `params` is an object, `params.name` is a string and `params._meta`, when present, is an
   object. An explicit null `_meta` is refused (`bad_call`).
3. The token has an `aud_sha` (`no_document`); `_meta["daimon/audience"]` is a string
   (`document_not_string`) whose hash is `aud_sha` (`document_not_signed`).
4. The string is a version-2 document, or a version-3 one (section 11) (`unknown_version`; any field missing, extra, of the wrong
   type or malformed, and any combination section 3 forbids, `document_unreadable`) for this
   server (`other_server`).
5. The place is not `unreadable` (`place_unreadable`).
6. The tool is listed as a read or a write (`unknown_tool`). A call that names a step runs only a
   tool declared for steps (`not_for_steps`), and such a tool runs only for a step (`needs_step`).
7. The operation fits the tool: a `read` or `owner_read` runs only a read (on a write: `needs_a_card`), and a
   `card_write` or `gate_off` only a write (`wrong_operation`). A `file_edit` runs only a
   `file_grant` (anything else: `needs_a_card`), and a `file_grant` runs only a `file_edit`
   (`wrong_operation`). A `personal` caller's change runs only when `personal_writes` lists the
   tool (`needs_a_card`).
8. A `gate_off` on a write declared as `needs_a_person` is refused (`needs_a_card`), before its
   arguments string is read: missing or wrong, the refusal is the same.
9. A `file_grant`'s arguments are checked against `op` first (section 5). Their `file` must be a
   string equal to the operation's `file` (`other_file`). Then `until` must not have passed, nor
   be more than 1,800 seconds ahead, each with 5 seconds of leeway (`grant_ended`).
10. A read runs on its own arguments. Omitted or null arguments mean `{}`. The Python package
   accepts a mapping and returns an independent copy made of plain JSON values. Other arguments
   are refused (`bad_call`). A write runs on its approved arguments alone (section 5).

Steps 4 to 9 after the document is read are one check of the operation. `Door.recheck(call,
tool)` makes it again on a verified call, for a server whose tool runs apart from where it called
`Door.call`: `tool` must be the tool the call named (`different_call` otherwise), and the call's
signed arguments string must still be the one its `op` signs. It returns the checked `Call` to
execute, with freshly parsed signed arguments for a write.

| Stage | Codes | The server answers |
|---|---|---|
| `door` | `unknown_key`, `bad_token`, `expired`, `lives_too_long`, `other_route`, `other_workspace`, `already_used`, `erasure_body_differs`, `erasure_malformed`, `question_malformed` | HTTP 401, no data |
| `document` | `bad_call`, `no_document`, `document_not_string`, `document_not_signed`, `unknown_version`, `document_unreadable`, `other_server`, `place_unreadable`, `unknown_tool`, `wrong_operation`, `needs_step`, `not_for_steps` | an error result, no data; the tool does not run |
| `approval` | `needs_a_card`, `different_call`, `other_file`, `grant_ended` | an error result that says nothing changed |

The codes are stable. A refusal's `reason` is for logs and may change. Daimon explains a
`needs_a_card` on an unattended write as a change that needs a person to ask for it in chat.

## 5. A write's approval and the arguments it runs on

For a write, Daimon sends the approved arguments as ONE exact string in
`params._meta["daimon/arguments"]`: compact JSON in member order, no spaces, UTF-8, `{}` when
there are none. The document's `op`, in a `card_write`, a `gate_off` and a `file_grant` alike,
binds the approval to this server, this tool and this string:

```
op = base64url_no_padding( SHA-256( UTF-8 of "<server>\n<tool>\n<arguments string>" ) )
```

`<server>` is the document's `server`, `<tool>` is `params.name`, and `<arguments string>` the
`daimon/arguments` string exactly as received. The package (`Door.call` and `Door.recheck`):

1. requires the string, hashes it as above and compares the result with `op` in constant time;
2. parses it as strict JSON (section 3: no repeated key, no `NaN`, `Infinity` or number too
   large to be finite) and requires one object;
3. returns the parsed object as `call.arguments`, and the string as received as
   `call.signed_arguments`. The server must RUN THE TOOL ON IT: whatever `params.arguments` held
   is replaced by it before the tool's schema is checked. Nothing is compared between two copies
   of the arguments, so no language's number rules can disagree. A receiver written without the
   package whose parser loses big integers parses with a type that keeps them.

The document reader checks only the 43-character base64url shape of `op`. Approval checks its
exact equality with the computed digest after the operation and restricted-write checks. Any
failure is `different_call`, and nothing runs. A read is not touched: it runs on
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

A done or failed answer should also carry `_meta: {"daimon/effect": ...}`, what the tool did:
`changed` (everything asked was done), `unchanged` (nothing was), `needs_input` (the tool needs
another value first, and nothing was done) or `partial` (a part was done). The tool sets it from
the service's own answer. Nothing works it out from text. Without it Daimon tells a person who
confirmed in their own app that it does not know whether the change happened.

A `file_edit` tool must mark every answer, including refusals. Use `daimon/effect` for a known
outcome or `daimon/outcome: unconfirmed` when the outcome is uncertain.

A read or a `file_edit` that concerns one file may carry
`_meta["daimon/file"] = {"v": 1, "id": FileId, "kind": "document" | "spreadsheet" |
"presentation", "title": <at most 1,000 characters>, "can_edit": true | false, "owner": <at most
320 characters> | null}`, exactly these members (`FileFacts.meta()`). Daimon uses it to name the
file when it asks the person, and never shows it to an agent. A field of another shape is ignored;
the answer still stands.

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
- That `reader_emails` or `github_id` grants anything by itself. Both are reserved (section 3).
- That a caller names a person. A personal result requires a verified person and their private
  place. An eligible observer or unattended private read names that person. A live shared read
  with `own` may check private access for comparison and release only the withholding Boolean.
  Room runs, unattended writes and unverified agents have no personal authority.
- That a write without a card is a person's. `gate_off` by `routine` was approved by nobody.
- That `own` opens anything in the room's answer. It is for comparison only (section 3).
- That an empty private result means the person's chat was searched: read `private_coverage`.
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

They are for a made-up server `acme-records`, whose read is `records_search` and whose writes
are `records_add` and `records_share`, which needs a person. Each file gives the public key,
issuer, server name, the time to verify at (`verify_at`), the token, the path, the request body
and `expected`; a tool call's file also gives the workspace (`chat:workspace-1`), `reads`,
`writes` and `needs_a_person`. When present, `file_edits` lists the tools of kind `file_edit`,
`personal_writes` the write tools a person's own client may call, and `step_tools` the tools only
a contained step may call, each with its kind. The `expected`
field describes the outcome:

- a call that runs: `"outcome": "ran"`, the `tool`, the `arguments` it runs on,
  `signed_arguments` (a write's arguments string as received, null for a read), and the
  `reading`: the whole document as the receiver reads it, every field in the document's own
  shape without `v`, the caller with its `entry` and `attended`;
- a refused request: `"outcome": "refused"`, its `stage`, `code` and `retryable`; it runs
  nothing (`"tools_run": 0`). `sent_twice` means the same request is sent twice and the second
  is refused.

What they show:

- **Callers.** A live person in a room, a thread and a direct message (`room-search`,
  `thread-search`, `dm-search`); a person's own client (`personal-read`); a routine with no
  destination, unplaced (`routine-without-a-destination`), and in its owner's private place
  (`routine-private-read`); a workflow poll (`observer-read`); an unverified agent
  (`agent-closed`). Refused: a routine that names its owner in a room (`room-routine-owner`), a
  personal client's change on a server that lists none (`personal-write`), or with no place
  (`personal-write-unplaced`), an observer's write (`observer-write`).
- **Owner reads.** A private routine's read (`owner-read`) runs on a read tool. Unknown operations
  (`unknown-read-operation`) and owner reads by a live caller, a timer or continuation, a routine
  without a person or a routine in a room are refused. An owner read on a write is refused.
- **Writes.** On a card (`write-card`), without one by the operator, a saved allow or the
  approvals switch (`write-by-operator`, `write-by-rule`, `write-by-admin`), and by a routine, a
  workflow and a continuation (`routine-write`, `workflow-write`, `continuation-write`), each run
  once on the signed arguments. A write that needs a person runs on a card (`restricted-card`)
  and is `needs_a_card` without one, even with no arguments string (`restricted-automatic`,
  `restricted-routine`). Refused: a read on a write (`write-without-a-card`), a write on a read
  (`card-on-a-read`, `automatic-on-read`), other or missing arguments
  (`write-card-other-arguments`, `automatic-other-arguments`, `automatic-missing-arguments`), a
  routine's card, a person approved as a routine and a routine's write with no place
  (`routine-card`, `live-by-routine`, `unplaced-routine-write`). A person's own client makes a
  change the server lists (`personal-write-allowed`).
- **One file.** These servers also declare `file_edits`. An edit from a private chat (`file-edit`)
  and from the person's own client (`file-edit-personal`). Refused: another file
  (`file-edit-other-file`), a permission that ended or lasts too long (`file-edit-ended`,
  `file-edit-too-long`), one from a room (`file-edit-in-a-room`), a card on an edit
  (`file-edit-on-a-card`), a file permission on another write (`file-permission-on-a-write`).
- **History.** Opened and closed threads with `public_only` (`thread-search`), `public_only`
  and `closed` alone (`history-public-only`, `history-closed`); the old open mode is refused
  (`history-open-invalid`).
- **The comparison scope.** Established and empty (`room-search`), and with Spaces and history
  in a Space room and outside every Space (`room-with-own`, `outside-with-own`); refused in a
  private place and on a write (`private-with-own`, `write-with-own`).
- **Private coverage.** `checked` (`dm-search`), `unsupported`, `unlinked` and `stale`
  (`private-unsupported`, `private-unlinked`, `private-stale`); refused with chat opened
  (`private-coverage-conflict`).
- **A contained step.** A read and a write by a step (`step-read`, `step-write`) and the question
  about one (`step-question`), whose `expected` gives the `step` asked about. Refused: a step on an ordinary
  tool (`step-on-an-ordinary-tool`), a step's tool without a step (`step-tool-without-a-step`),
  a person naming a step (`step-by-a-person`) and a changed question (`step-question-changed`).
- **Other fields.** A guest's Space (`guest-space`), a reserved GitHub id (`github-id`); refused:
  a standing, a revision and a GitHub id of the wrong kind (`invalid-standing`,
  `invalid-policy-revision`, `invalid-github-id`).

The examples use both imported and absent company emails. When Daimon has no verified address,
both email fields are null. `staff-room-search` is a room where every
reader is staff, `room-search` a room where they are not all staff, and
`space-room-without-a-space` a room of a Space that attaches no server, where
`all_readers_internal` is false whoever reads it. `reader-emails-reserved` is a reserved reader
list read as given, which Daimon's first signer will never send. Every address is at
`example.test`, a name reserved for tests.

Every example that runs is also refused when its token is sent again. `erasure-preview.json`
and `erasure-erase.json`, the two accepted erasure requests, are kept from the earlier examples
(not written by `write_examples.py`) and read as their body says; they name no workspace and no
tools. The combinations no example shows are each tested in the package's own tests.

The signing key is FOR TESTS ONLY: it is derived from a public phrase in `write_examples.py`,
so anyone can sign with it.

The four files in `card/` are examples of Daimon's planned approval cards and refusals
(section 10), frozen until they are replaced by tests of the cards themselves.

`SHA256SUMS` freezes this file, the two kept erasure requests and the four cards: each changes
only with a written revision of this contract, its checksum updated in the same change.

## 10. Planned: Daimon's side

Daimon signs version 2 today. This is the plan its side is built from, and it does not say which
other items are built. Each item lands with a written change to this file.

- **Signing version 2.** Daimon builds the document from its own decision about the call, signs
  it with a `kid`, `ws` and `aud_sha`, and sends `daimon/audience` and, for a write,
  `daimon/arguments`. Its duties, beside the rules of section 3:
  - The caller is classified by the verified entry path of this invocation: an earlier attended
    turn never makes a timer or continuation attended. Daimon decides the place with the run's
    verified principal before it leaves out an owner the document must not name.
  - One decision per call, in this order: an explicit denial or disabled tool stops it; a write
    that needs a person needs a live person's fresh card, and every other caller is refused; an
    explicit `ask` needs approval (an unattended run stops, unless a workflow's exact approved
    proposal satisfies it); an admitted read is `owner_read` only for an unattended `routine`
    with a person in their `private` place when Daimon has verified that the job can only read
    and report to that person; every other admitted read is `read`; a live person's write under a
    permission is `gate_off` by `rule`, `admin` or `operator`, otherwise a card; an admitted
    unattended write is `gate_off` by `routine`. After a card press, check denial and disabled
    status again before execution. The card belongs to the run that asked for it, is consumed
    once in that run, and resumes that run after approval.
  - The caller's email only with imported evidence that passes section 3's rule, else two
    nulls; `reader_emails` null.
  - Each Space's real settings for this server and the asker's standing, `policy_rev` as
    decided, `public_only` for established Discord history with authorized rooms and known
    exclusions; `closed` otherwise, including empty and unavailable history. Preserve
    limited-parent and limited-thread exclusions even without current metadata, and every explicit
    exclusion in `closed_threads`. Every thread needs independently established evidence connecting
    that exact thread to an authorized parent in the same workspace. The server may use its recorded
    relationship or another authoritative relationship available to it. An entry in `open_threads`
    establishes public type, not parentage, and supplies no parent id. If no authoritative
    relationship establishes the parent, keep the thread closed; never infer it from the only
    listed room or an unrelated call's destination. An unlisted thread additionally needs positive
    public-type and matching-parent evidence from the copy. Explicit closure, private evidence and
    contradictions always win. Apply this identically to the room and `own` scopes. `own` comes from
    the asker's real
    direct-message decision (null when the route does not take part or the comparison failed),
    and `private_coverage` chosen `unsupported`, then `unlinked`, then `stale`, else `checked`.
    Member standing takes precedence when membership and guest access both apply. A guest's
    access is pinned to the room for which it was verified. Stale private chat history gives
    `private_coverage: "stale"` only
    after the private destination is established; failure to read the decision is `unreadable`.
    Apply the same history rule in the room and `own` scopes.
  - Identity lookup and pending erasure have these distinct consequences:

    | Condition | First sender's rule |
    |---|---|
    | Successful lookup establishes no eligible email evidence | Send two null email fields. Continue with independently established authority. |
    | Required identity lookup fails | Stop the affected call before signing or dispatch. Return an unavailable decision, retryable for a transient lookup failure. Never substitute absent identity, anonymous authority or stale private coverage. If represented by the existing unreadable-place mechanism, use `place_unreadable` with the corresponding retryability. |
    | Erasure pending | Refuse personal signing and any ordinary call that would name that person. No automatic retry of the personal call, new sign-in, link or release of personal results while pending. Continue the separate erasure protocol. Independently authorized anonymous room work may continue. |

    A failed lookup during release also discards the affected read result. Neither condition
    permits a blind repeat of an already dispatched write.
  - The examples are then regenerated from Daimon's own sender as well.
- **The entry.** Daimon's settings for a door server: its registered name, its one workspace,
  its tools as reads and writes and the writes that need a person (from the reviewed tool
  registry), and whether it takes erasure requests. Operator commands to prepare, check and list
  them.
- **Approval cards.** The card a person presses for a write, its limits and plain words, and the
  refusals before any card (`card/`).
- **Answers.** Record a write before returning its receipt; after a lost answer, never repeat
  the write blindly. Read `daimon/outcome` and `daimon/link` on a write's answer. Recompute
  authority before releasing every read, including one without withholding metadata; discard a
  changed answer in full. Check release authority before consuming `daimon/withheld`, then remove
  that mark before showing the answer.
  A private offer starts a freshly authorized answer.
- **Every reader's email.** Whether Daimon collects and sends the verified addresses of everyone
  who can read an answer is not decided. Its form is reserved as `reader_emails` (section 3);
  until then Daimon sends null.
- **Sending erasure requests**, their retries, and binding them to a workspace.

## 11. A contained workflow step

A contained step is one step of a Daimon workflow that holds only the tools its workflow lists,
works on one item, and keeps nothing of what it reads. When its tools are a company's own, that
company's server holds the item and the outcome, and Daimon keeps ids, codes and the outcome's
word. The server is the record of what was decided: a step that Daimon stopped can read cancelled
or failed there while the server holds its outcome. This section is what such a server must do. `Door(..., step_tools=(("records_item",
"read"),))` declares the tools for these steps, each a `read` or a `write`. None of them is in
`tools`. `closed` is the one profile.

**Document version 3** is version 2 with one more required field, `step`. Only the caller
`{"kind": "unattended", "entry": "run", "person": null}` may carry it.

```
Step = {"workflow": Identifier, "version": Revision, "run": Identifier, "step": Identifier,
        "attempt": Identifier, "generation": Revision, "item": ItemId, "profile": "closed"}
ItemId = 1 to 128 of A to Z, a to z, 0 to 9, `_` and `-`
```

`step` names one visit of the step for one item, for the life of its run. `attempt` and
`generation` name one try of it: a later try always has a higher `generation`, and no
`generation` is used twice. `item` is an opaque reference the server issued. Put nothing in it
that says what the item is: Daimon stores it, and its shape does not make it secret.

The server must:

1. Read the item by the signed `item` alone. No argument names one. It pins the item to `step` on
   the first call, and refuses another later.
2. Give a step only writes that record their change and its outcome in one transaction. An
   outcome belongs to `step`, and there is at most one. The tool's answer then carries
   `_meta: {"daimon/step": "done" | "failed"}`; an answer without it leaves the step running.
   A second ending call answers what is recorded and changes nothing.
3. Refuse every call whose `generation` is closed, before it looks at an existing outcome.
4. Keep outcomes and closures in one durable store shared by every path, replica and replacement
   under one origin, issuer and audience, for as long as a run can be tried again. Two stores
   would answer differently about one step.

**The question.** `POST <origin of the server's url>/daimon/v1/step-outcome`. Its token carries
`iss`, `aud`, `iat`, `exp`, `jti`, `ws`, `purpose: "step_outcome"` and `body_sha`, and is refused
on every other route. The body is exactly `{"v": 1, "step": Step}`; another body than the signed
one, or another shape, is `question_malformed`. `Door.step_question` checks both. In ONE
transaction the server then answers `200 {"v": 1, "attempt": <the attempt asked about>,
"outcome": "done" | "failed"}` when `step` has an outcome, or closes the asked `generation` and
every lower one of `step` and answers `"outcome": "none"`. It answers nothing about a `step` whose
pinned item is another one. Daimon asks when it lost the answer of an ending call, and starts no
new try of that step before it has one of these answers.

A call the server let in before a closure may still finish its read afterwards. It can record
nothing: the closure and the outcome are checked in one transaction.
