# The Daimon door: what an attached server receives, and what it must do

This is the contract between public Daimon and any server attached to it. It is true of the
Daimon code it was written against: the door, the one approval card with its plain words and progress,
the entry's tools block, routines that write alone, the route for a person's own client signed in through the hub,
and key rotation. It names no company, no vendor and no data. The door and a receiver's side ran between two
separate programs over real HTTP (an end-to-end test that lives with the receiver's own tests,
not in the public repository). The recorded examples in section 11 are made by Daimon's own sender code.

"Daimon" means the relay inside the Daimon MCP service, and the chat apps that draw its cards.
"Server" means the attached MCP server.

**The reference receiver.** Every check this contract asks of a receiver that is the same for
every server is implemented once, in the public Python package `daimon-door` (`packages/door` in
the Daimon repository): the token (section 2), the audience document (sections 3 and 4), the
proof of a write and the arguments it runs on (sections 5 and 10), the "could not confirm" mark
(section 5) and the erasure request (section 8). Where this text and the package differ, that is
a bug in one of them; the package's tests replay every recorded example (section 11). What a
server decides for itself is not in it: what a Space's settings open, which of its writes need a
person, what a tool does, and how it stores spent token ids, receipts and erased people.

## 1. How a server is attached (the relay entry)

One entry per server in the deployment settings (`DAIMON_MCP_IDENTITY__SERVERS`), type
`SignedIdentityServer` (`packages/core/daimon/core/config.py`). Daimon holds one Ed25519
signing key for all servers (`DAIMON_MCP_IDENTITY__SIGNING_KEY`); the server holds the public
key. Every flag below defaults to off, so a server that was attached before sees nothing new.
Every flag that adds a claim or a field is opt-in because a server that does not know it may
refuse or misread it. The one exception is the `door` block: a door entry is signed for every
caller kind Daimon can verify, so the per-kind flags (`routine_claims`, `wake_claims`,
`dm_routine_claims`, `agent_chat_claims`, `web_claims`, `watch_claims`) belong to an entry without
`door` only, and are refused beside it. An entry with an unknown field is refused when settings load.

| Field | Default | Meaning |
|---|---|---|
| `name` | required | Lower-case letters, digits, dashes. Names the route `<app root>/mcp-identity/<name>` and the connector route `/connectors/<name>`. |
| `url` | required | The server's MCP endpoint (https, no credentials in it). |
| `auth` | `signed` | `signed`: Daimon signs a token per call. `bearer`: a fixed secret; none of the fields below apply, and `door` is refused. |
| `issuer`, `audience` | `daimon`; the entry's `name` | The token's `iss` and `aud`. The server checks both. The audience is also the `server` of every audience document (section 3), so the one registered name is what the server checks everywhere: an entry with a `door` that sets another audience is refused. Set `issuer`, or the audience of a signed server without a door, only when the server expects something else. (`bearer` has neither.) |
| `workspaces` | none (all) | Chat workspaces allowed to use this server, as `<platform>:<id>`. `daimon mcp identity-entry` fills in the deployment's one chat workspace when the entry names none; with none or several it refuses and says to name one (section 12). |
| `ca_certificate` | none | PEM to trust for this server's TLS. |
| `agents` | none (all) | Agent names allowed to use it. |
| `channel_scoped` | true | True: an agent using the server stays in its channel. False: the server checks each call's person and place itself. |
| `requester_meta` | false | Send who asked in `params._meta` (older, unsigned form). |
| `wake_tools` | empty | Tools whose call carries a link the server posts to when long work ends. |
| `agent_chat_requester` | false | Name the person on an agent-chat turn they drive signed in to the hub. |
| `routine_claims` | false | Sign a routine's run with `routine`, `rev`, `owner`, `room`. Only without `door`. |
| `wake_claims` | false | Sign a call with no fresh message with why it runs (`wake`). Only without `door`. |
| `dm_routine_claims` | false | Also sign a routine that posts to its owner's DM. Needs `routine_claims`. Only without `door`. |
| `agent_chat_claims` | false | Sign an agent-chat turn with `chat: agent`. Only without `door`. |
| `web_claims` | false | Sign a web-app turn (`via: web`). Only without `door`. |
| `watch_claims` | false | Sign a watch's poll with `watch`, `owner`, `room`. Without it a watch's poll is signed as the agent alone. Only without `door`. |
| `personal_claims` | false | Let a person's own client call the server, signed as that person in their own place, but only when a Space they belong to lists the server. Two kinds of client: a CLI key, at `<app root>/mcp-identity/<name>`; and a client signed in through the Daimon hub (the Claude Code plugin's sign-in), at `<app root>/<platform>/mcp-identity/<daimon_id>/<name>`. See "A person's own client" below. Off: refused (403) and the server hears nothing. |
| `door` | none | **The door.** Present: send the audience document in every `tools/call` and its hash in the token, sign every caller kind Daimon can verify (a routine, a wake, a routine that posts to its owner's DM, a web turn, a watch poll), and classify the server's tools from its `tools` block. Needs `auth: signed`. Everything that only means something at the door is inside it; see the next tables. Absent: the server is signed as before and gets no document. |

The `door` block (`DoorSettings`). Every setting has its place here because it means nothing
without the door; a combination that means nothing is refused when settings load. An installer
types only what the server cannot say about itself: the entry's own fields (`name`, `url` and
the caller settings above) and, where wanted, the settings below. Daimon prepares `tools`
("The installation input", below).

| Field | Default | Meaning |
|---|---|---|
| `tools` | required | Daimon's reviewed classification of the server's tools, stored whole (next table) as `daimon mcp identity-entry` prepared or checked it. Every tool the server has must be in exactly one of `reads` and `writes`; a tool in neither is refused, and so is a tool in both. At least one tool in all. See section 7. |
| `identity_links` | empty | Which of the person's links the document names: `email`, `github`. `email` also sends `email_how`. |
| `display_name` | none | The name a person reads for this server on a card ("Acme Records"). Up to 40 plain characters. With none, the card uses the entry's `name`. |
| `result_link_prefixes` | none | `https://` addresses. A result link (section 5) is shown only if it starts with one of them, as a whole address part. With none, no link is ever shown. |
| `own_settings` | absent | Absent: the server reads nothing of a person's private place, Daimon sends no `own` part (section 3) and offers no private answer. Present, even empty: Daimon reads `result._meta["daimon/withheld"]` from this server's answers (section 6) and sends the document's `own` part. Empty: the rooms only. Named keys: the keys of a Space's settings block that `own` also forwards, the ones the server needs to look for what it left out; any key not named is never sent inside `own`. Daimon's code names no key of any server. |
| `erasure` | false | Send this server a signed erasure request when a person is erased. See section 8. |

The `tools` block (`DoorTools`), as stored. Every part is required in the stored block, which
Daimon prepares; the installation input may leave parts out (below).

| Part | Meaning |
|---|---|
| `version` | The first 12 hexadecimal digits of the SHA-256 of the other five parts, written as compact JSON: keys sorted at every level, `,` and `:` with no spaces, UTF-8, `ensure_ascii=false`. Daimon computes it when it prepares the block, over the parts as it reads them (card words trimmed of spaces around them), checks it when settings load and refuses the entry when it does not match, so a half-edited copy is caught. A supplied version that does not match is refused, never repaired, and so is a supplied block whose card words reading would change. Any change to a list or to a card word is a new version. It catches accidental edits only: it does not authenticate the server or prove the lists right. |
| `reads` | The tools that only read. A read is never held for a card because of its class. |
| `writes` | The tools that may change something. They follow the write rules (section 5), and their answer is always delivered, so it carries a receipt, never data (section 7). |
| `needs_a_person` | Writes that no run nobody watches may make alone: a routine, a watch that acts, any headless run. Each must also be in `writes`. With nobody there Daimon refuses such a call before anything is sent; with a person there it always asks, on a card and a fresh press for the exact call. No saved allow, approvals-off setting, operator list or connector `auto` skips it, and the receiver accepts only a `card` proof for it. See "Writes nobody watches" in section 5. Not the same as `cannot_undo`, which only adds a line to a card. |
| `cannot_undo` | Writes whose card also says "This can't be undone." The server knows what its tools do, Daimon does not. Each must also be in `writes`. A tool not on the list gets no line; that is not a claim that it can be undone. |
| `display` | Per write tool (every key must be in `writes`): `question` (up to 100 characters), `button` (up to 30), `done` (up to 100) and `fields` (`path`, with `[]` for each list item; `label`, up to 60 characters, with `{n}` for the item number). All text is plain lines with no hidden character. A value with no field is shown under its path. A tool with no entry gets the generic card (section 5). |

**The installation input.** `daimon mcp identity-entry FILE` takes the entry and stores one
result, the complete block above. The input's `door.tools` may be a complete block, `version`
included (for example one a server prints from its own code; Daimon cannot tell who made a block
and does not need to), or `reads` and `writes` with the other parts left out (they are then
empty and Daimon stamps the version), or only some of these, or nothing (most often only `name`,
`url` and the entry's own fields).

**Discovery** is the default. Daimon asks the server `tools/list` through the same signed route
the check uses (signed as the agent alone, no person, no place; section 2), and classifies each
advertised tool the input does not list from its standard MCP annotations:

| Advertised | Prepared as |
|---|---|
| `readOnlyHint: true`, and `destructiveHint` not true | a read |
| `readOnlyHint: false` | a write; with `destructiveHint: true` it is also proposed for `cannot_undo` |
| no `readOnlyHint`, or one that is not a boolean | undeclared: the input is refused, naming the tool, until the input lists it |
| `readOnlyHint: true` and `destructiveHint: true` | a contradiction: the input is refused, naming the tool, until the server fixes it |

Daimon then compares the whole block with the server exactly as the check does (section 7), and
refuses the input on anything the check would fail: a listed tool the server declares the other
way, a stored read whose only declaration is `destructiveHint: true`, a listed tool the server
does not advertise, a contradiction, and an advertised tool in neither list. A tool the server
declares is stored as it declares it. Only an undeclared tool is resolved by listing it in the
input's `reads` or `writes`; the input lists just those, and discovery still classifies the rest.
Each listed undeclared tool is named for review, in the same words the check uses. Nothing is
ever guessed to be a write, and the ordinary MCP fallback by tool name is not used.
`destructiveHint` does not mean "cannot be undone": it only proposes the warning, and the
operator confirms the proposal by storing it or chooses by giving `cannot_undo` in the input.
`needs_a_person` is never inferred: no annotation expresses it. `display` is never inferred: a write
with no entry gets the generic card (section 5).

**Offline.** With `--offline` the server is not asked (it is not running yet). The input must
then give `reads` and `writes`, or a complete block, and the review says plainly that the entry
was not compared with the running server and names the check to run once it is.

**The review.** Before the setting line, the command says in plain words what the stored entry
does: how many tools only read; which changes can run on their own in routines; which always need
a person (or that none does); which cards say they can't be undone; any proposal from
`destructiveHint`; each listed tool that does not declare whether it only reads; and, offline,
that nothing was compared with the server. The review goes to
standard error; standard output carries only the setting line and the public key.

The stored block is Daimon's own classification, not a hint from the server: a live advertisement
of `tools/list` never changes policy. `daimon mcp identity-check-tools` compares the block with
what the server advertises, by the same reading of annotations (section 7), and an operator
`effects` pin that contradicts the block is refused when settings load. A tool in `reads`
is never held for a card because of its class: no card on any route, in a chat, a routine or a
watch (only a rule the operator or the agent set for that very tool can ask or refuse it). A tool in
`writes` follows the write rules (section 5). When a call runs, the server's annotations are not
read: the stored lists decide. The classification belongs to the ENTRY a call is relayed through, whatever name an
agent attached the server under. The operator's own per-tool pin or deny list, and an agent's own
rule for a tool (ask, deny, disabled), still win over the lists; section 5 gives the one order.

On an entry without `door`, a caller kind that is not opted in is signed as the agent alone. On a
door entry every kind is signed, but one whose validation fails (a routine, step, watch or wake
Daimon cannot verify) is signed as the agent alone too. Signed as the agent alone, the token carries
no `sub`, `channel`, `msg`, `room`, `routine`, `watch`, `wake` or `via`, and the document is closed
with no person and no identity links. The token and the document come from ONE classification of
the caller, so they never disagree. Daimon never guesses a place.

**Who the document names.** `person` is set only for an attended turn (the asker), a person's
own client (`handle`, `attended: true`), and a run reading for its owner in the owner's own place (a routine that
posts to its owner's DM, a watch report to the DM). A run that posts to a shared room, a
continuation, and a caller with no verified place name nobody: the owner or recipient is never
the authorized person. Identity links follow the person: present only when `person.sub` is.
For an account whose erasure is pending, the document names nobody (section 8).

A door server's stored entry must classify its tools: the entry is refused when settings load if `door` has no
`tools` block, the block's `version` does not match its other parts, it lists no tool, lists one
in both `reads` and `writes`, or names a tool of `needs_a_person`, `cannot_undo` or `display`
outside `writes`; if an operator `effects` pin contradicts the block; if it sets a caller-kind
flag (`routine_claims`, `wake_claims`, `dm_routine_claims`, `agent_chat_claims`, `web_claims`,
`watch_claims`) together with `door`; or if it has `personal_claims` without `door`.

**A person's own client.** With `personal_claims` a person's own MCP client reaches the server
signed as that person in their own private place. There are two kinds, and the server cannot
tell them apart (both carry `via: personal`):

- A CLI key of their own (never an agent, coding or operator key), at
  `<app root>/mcp-identity/<name>`.
- A client signed in through the Daimon hub (the Claude Code plugin's OAuth sign-in, not a key),
  at `<app root>/<platform>/mcp-identity/<daimon_id>/<name>`. The `<daimon_id>` in the path is the
  one thing that chooses the workspace (the id the hub's `list_daimons` hands out); a path for a
  workspace the person's sign-in does not cover, or an id that does not exist, is refused (403)
  and the server hears nothing. One sign-in covers every server and every workspace the person
  has; a client may still run the sign-in once per URL. The hub's discovery documents for the
  path are at `<app root>/.well-known/oauth-protected-resource/<platform>/mcp-identity/<daimon_id>/<name>`.
  A person is refused here if no daimon is visible to them in that workspace.

Either way the call is `entry: "handle"`, `place: "private"`, `attended: true`,
`person.sub` = `<platform>:<user id>`, `ws` the workspace, and the token carries `room: "dm"`,
`via: "personal"`, the nil UUID as `agent`, and no `channel`, `msg`, `routine`, `wake` or `watch`.
It works only when the workspace's Spaces switch is On and a Space the person is a member of lists
the server. A person whose Spaces do not list it, and any call with `personal_claims` off, is
refused (403), not given a closed document. A write from a person's own client carries
`proof: {"kind":"none"}`: no card can be shown there, so the server refuses it; a card the same
person pressed in a chat turn is not spent by it.

What a person's own client sees (the relay does this itself; the server does not have to):

- `tools/list` shows only the entry's `reads`. A tool in `writes`, or in neither list,
  is never listed. A server must not rely on seeing a write from a person's own client.
- A `tools/call` for a tool in `writes` is refused with the code `change_needs_chat`; for a
  tool in neither list, `not_set_up`. Nothing is forwarded in either case. The server's own
  `proof: none` refusal of a write remains a second defence.
- The bearer is checked before the server name, so an unknown server and a known one look the
  same to a caller who is not signed in. A personal key naming a server its Spaces do not list
  gets 403 `not_open_to_you`, the same for an unknown name. The hub's discovery route answers for
  any server name.
- Every refusal has the shape in "Refusal bodies" (section 7).

## 2. The token

An EdDSA JWT in `Authorization: Bearer ...` on every HTTP request Daimon makes to the server,
including `initialize`, `notifications/initialized` and `tools/list` (Daimon signs a fresh token for each). It lives 120 seconds and has a fresh `jti`: a server must
spend each `jti` once, on EVERY request, never only on `tools/call`; with more than one server
process the spent `jti`s live in the one shared database (a token one process spent is
refused by the other). A client library that reuses one header for a whole session cannot sit
between Daimon and a server. The header is `{"alg":"EdDSA","typ":"JWT","kid":<key id>}`. `kid` is the first 16 characters of the
base64url SHA-256 of the signing key's 32 raw public bytes, so both sides derive it from the key
and nobody names keys by hand. A receiver holds a small set of Daimon's public keys by `kid` and
refuses a token whose `kid` it does not hold, or that has none, on the MCP route and the
erasure route alike. **Rotation, with no downtime:** Daimon's settings hold `signing_key` (the
one it signs with) and optionally `next_signing_key` (not used to sign: it exists so both public
keys can be listed). (1) Add the next key's public half to every receiver, which then accepts
both. (2) Move the next key into `signing_key`: tokens carry the new `kid` from the next request
on. (3) Remove the old public key from every receiver; a token signed with it is then refused.
(Tested on both routes.) While a `next_signing_key` is set, `daimon mcp identity-public-key`
prints every key to give the receivers in one block: the key signed with now and the next one. The single-use ids (`jti`) of expired
tokens are removed by a bounded delete on a timer of the receiver's own, never inside a request.

Claims, each present only when it applies:

| Claim | Meaning |
|---|---|
| `iss`, `aud`, `iat`, `exp`, `jti` | Standard. |
| `agent`, `agent_name` | The agent making the call. |
| `sub` | The person: `<platform>:<user id>`. Absent when nobody asked (a routine, a watch). |
| `ws` | The chat workspace: `<platform>:<id>`. |
| `channel`, `msg` | The room and the message the call answers. Only with a person's turn. |
| `room` | Kind of place the answer goes to: `team`, `narrow`, `dm`, `contained`, and so on. `contained` means it posts nowhere. |
| `room_by` | `mark` when an admin marked the room a team room. |
| `routine`, `rev`, `routine_name`, `owner` | A routine's run: its id, revision, name, and owner (`<platform>:<user id>`). `owner` is who receives the result; it is not `sub` and grants no read. |
| `workflow`, `workflow_rev`, `workflow_name` | A workflow's step, with or without an agent, or its poll, signed like a routine. |
| `wake` | Why a call has no fresh message: `turn` (a person's turn still running), `timer`, or another continuation reason. Never together with `routine`. |
| `chat` | `agent` for an agent-chat turn a signed-in person drives, only on a server WITHOUT the document and with `agent_chat_claims`. On a server with the document an agent-chat turn is the agent alone: it has no verified place, so the document names no person and the token carries no `sub` and no `chat` (one classification for both). |
| `via` | `web` for a web-app turn (`channel` is then the web chat id, never a chat app channel). |
| `watch` | The watch whose poll this is. |
| `aud_sha`, `spaces`, `policy_rev` | With `door`, on `tools/call` only: SHA-256 of the document, the names of the Spaces it opens, the policy revision. |

`initialize` and `tools/list` carry the token without `aud_sha`, `spaces` and `policy_rev`. A
token with no `aud_sha` and no document is the agent alone: the server treats it as a closed
document.

## 3. The audience document

Sent in `params._meta["daimon/audience"]` of every `tools/call` (version 1), as a **JSON string
value**: the exact text Daimon hashed, not a nested object. Daimon builds it
in one place (`packages/core/daimon/core/audience_signing.py`) and every signing site uses it:
the Managed Agents relay, the connector route used by Gemini, OpenAI and self-hosted agents,
watch polls and personal calls. A caller's own `daimon/audience` key is deleted before Daimon
writes its own.

| Field | Type | Meaning |
|---|---|---|
| `v` | int | Always 1 in this contract. See "Versions and unknown fields" below. |
| `server` | string | This server's relay name. A document made for one server is wrong for another. |
| `place` | string | `private`, `space`, `outside` or `unknown`. `unknown` means closed. |
| `entry` | string | `turn` (a chat or web turn, and a wake's continuation in its thread), `routine`, `run` (watch, a workflow's step or poll), `handle` (a person's own key), `unknown`. |
| `attended` | bool | A person is waiting for this answer now: an attended chat or web turn, and a person's own client (`handle`). False for routines, watches, timers and continuations. It does NOT mean a card can be pressed: that is what `proof` says. A person's own client is `attended: true` with `proof: none` on a write, so the write is refused. |
| `person` | object | Empty when nobody asked. Otherwise `sub` (`<platform>:<user id>`), `account` (Daimon's account id, a UUID string: the ONE id a server keys a person's saved data, receipts and erasure by; it never changes when an email, a chat account or a GitHub link does) and, when the entry lists them in `identity_links`, `email`, `email_how` and `github_id`. `email_how` is how Daimon came to hold the email: `imported` (an operator's import) is the only value a server may rely on to act for the person in another service under that email. Any other value, or none, means the email is not a proof of who the person is. A server must not derive a person id from `email`. `account` is absent only in a closed document or where nobody asked; a server that finds `sub` without `account` may derive an id from `sub` and must say so in its notes. |
| `spaces` | list | The Spaces that may be used here, each `{name, standing, settings}`. `standing` is `member` or `guest`. `settings` is that Space's block for this server, or null if the Space does not attach it. Daimon forwards the block without reading it. `settings: null` means the Space does not attach this server: a server opens NOTHING for such a Space, whatever it once saved for it. What a settings block's keys open is the server's own to define. |
| `chat_rooms` | list | History keys of the rooms whose chat may show here. |
| `readers` | list | Who can view the room, by id; empty outside a room. |
| `closed_threads` | list | Threads under a listed room that are left out. |
| `open_threads` | list or null | When not null, only these threads are read here (see "Threads" below). |
| `entry` and `attended` | string, boolean | ALWAYS present in every document (a write proof is checked against `attended`; `entry` says which kind of run it is and no proof depends on it). Daimon sends both in every document it signs. |
| `unlisted_threads` | string | What to do with a thread under a listed room that neither list names: `open` or `public_only`. See "Threads" below. |
| `room`, `thread` | string or null | The verified room and thread. `room` is null in a person's own place and for a routine with no destination. |
| `own` | object (optional) | Present only when the server's entry has `own_settings` (even empty), a person is named, this is not their own private place, and the place is open (`space` and `outside` both: a person who asks in a room that belongs to no Space is also told that something of theirs was left out). What the same person could read in their OWN private place (a DM): `spaces` (each `{name, standing, settings}`), `chat_rooms`, `closed_threads`, `open_threads`, `unlisted_threads`, built like the top-level fields, with two differences. (1) Each Space's `settings` carries only the keys the entry's `own_settings` lists (whatever the operator named). (2) `own.chat_rooms` is not a list: it is an object that groups the rooms by prefix, `{"discord:G1:": ["C1","C2"], "discord:G2:": ["C9"]}`. A room's prefix is everything up to and including its last `:` (empty when it has no colon); the room is `prefix + id`, so nothing is lost, and the long prefix is written once per guild instead of once per room. A receiver rebuilds the list by joining each prefix to each of its ids; the top-level `chat_rooms` stays a plain list. With a person who belongs to many rooms most of the document's size is the room list (about 20 bytes a room), not settings. It is inside the hash and Daimon decides it again at the release gate. A server uses it only to tell the person that something of theirs was left out of an answer shown to others, and to look in what they could read in their own place. It never widens what this place shows: a shared room's answer is made from `spaces` and `chat_rooms` only. The release gate decides `own` again from the same policy revision, facts generation and switch as the top-level decision, so `own` moves only when something the document already carries (`policy_rev`, `facts_generation`, the switch) moves: it adds no new reason to drop a read. |
| `private` | object (optional) | Present only in a person's own private place (`place: "private"`, a person named) when their private search could not include everything: `{"history": "no_chat" or "none", "elsewhere": "discord_dm" or null}`. `no_chat`: chat history is not read in this place (a Slack or Teams private chat); `none`: no linked Discord account, so there is no private chat history; `elsewhere` names `discord_dm` only when the person has one that works fully. It only informs: it never widens or narrows what the place shows, and a receiver that ignores it stays safe. Absent in a room, and where nothing was left out. |
| `policy_rev` | int or null | Revision of the policy the decision used. |
| `facts_generation` | int or null | Generation of the chat facts used. |
| `proof` | object | See section 5. Always present; `{"kind":"none"}` when nothing was recorded. It is **inside** the hash. |
| `reason` | string | Why the decision is what it is. A closed document carries a reason. The only value a server may rely on is `spaces_not_on`; treat every other value as free text for logs. |

Closed means `place: "unknown"`, `spaces`, `chat_rooms` and `readers` empty. A server must
treat a closed document as "this call may read nothing that depends on a place".

**The document is closed unless the workspace's `spaces` switch is On.** With the switch Off,
Report only, or unreadable, the document is closed with `reason: "spaces_not_on"` and
carries no Space settings. The gate re-reads the switch, so flipping it changes the hash. "Not on" is read from the switch's
state (`on`, `off`, `unreadable`); only `on` opens the Spaces.

### Versions and unknown fields

The receiver reads the document with strict types (a strict model in the receiver, no
coercion: `"1"` is not `1`, `"true"` is not `true`; a document that does not fit its own
version is refused as malformed).

- A receiver treats a `v` it does not know (anything but the integer 1, a boolean included) as
  CLOSED: `place: unknown`, nothing that depends on a place. It does not guess.
- Under a `v` it knows, a receiver IGNORES a field it does not know.
- Therefore Daimon may add a field under `v: 1` only when a receiver that ignores it stays safe.
  A field that NARROWS what a receiver shows (a new thing to leave out) must raise `v`, because
  an old receiver would ignore it and show too much. A field that only adds information, or
  only widens what a server that understands it may do, may ride along under the same `v`.
- Daimon freezes the exact field set of `v: 1` in
  `packages/core/tests/test_audience_document_golden.py`, so adding a field is a deliberate diff.

### The exact string

Daimon serialises the document ONCE: keys sorted at every level, separators `,` and `:` with no
spaces, UTF-8, `ensure_ascii=false`, `allow_nan=false` (a document with NaN or Infinity is never
built). That string is put in `params._meta["daimon/audience"]` as a JSON string value and is
the only form the hash is defined on:

```
aud_sha = base64url_no_padding( SHA-256( UTF-8 bytes of exactly that string ) )
```

A receiver hashes the string as it received it, compares to `aud_sha`, and only then parses it.
It never re-serialises. Daimon's release gate compares hashes of strings Daimon builds.
A document is about 1 KB in a team room, 0.7 KB in a DM and 0.5 KB closed.

### Threads (`closed_threads`, `open_threads`, `unlisted_threads`)

Daimon's decision lists threads it knows from its chat facts. A thread Daimon does not list (an
archived public thread its facts no longer carry, or one a server copied earlier) is judged by
`unlisted_threads`:

- `open`: `open_threads` is null; only `closed_threads` are shut. An unlisted thread reads like
  its room.
- `public_only`: `open_threads` is an allow-list. A thread in `open_threads` is read. A thread in
  `closed_threads` is never read. An unlisted thread is read ONLY if the server's own record of
  it says Discord made it a PUBLIC thread of a room in `chat_rooms` (a public thread has its
  parent's audience and cannot become private). A private thread, a thread the server records no
  type for, and a thread whose parent is not listed stay closed.

When `unlisted_threads` is `public_only` or `open` and `open_threads` is null, a thread is shut only if it is named in `closed_threads`; a receiver must not read that combination as "allow none". (Daimon itself sends `open` exactly when `open_threads` is null.)

A server that copies chat history therefore needs, for each message it copied: the thread id,
its parent room id, and the thread type as Discord gave it when the server saw it (public thread
or private thread). Daimon does not know what the server stores and does not read it. With
`unlisted_threads` `open`, or `public_only`, an archived public thread that neither list names is
read like its parent room; a thread whose parent is not in `chat_rooms` is not read. A document
with no `unlisted_threads` keeps the strict rule (an allow-list shuts every thread it does not
name). How one server stores threads is in its own notes, not here.

### Examples (trimmed; every document has all fields)

A room (a team channel, attended turn):
```json
{"v":1,"server":"tools","place":"space","entry":"turn","attended":true,
 "person":{"sub":"discord:111"},
 "spaces":[{"name":"deals","standing":"member","settings":{"folders":["a"]}}],
 "chat_rooms":["discord:G:C1"],"readers":["111","222"],"closed_threads":[],
 "open_threads":null,"room":"C1","thread":null,"policy_rev":7,"facts_generation":3,
 "proof":{"kind":"none"},"reason":"room"}
```
A DM (the person's own place):
```json
{"v":1,"server":"tools","place":"private","entry":"turn","attended":true,
 "person":{"sub":"discord:111"},"spaces":[{"name":"deals","standing":"member","settings":null}],
 "chat_rooms":[],"readers":[],"room":null,"thread":null,"proof":{"kind":"none"},"reason":"dm"}
```
A web turn: as the DM, with `entry: "turn"` and the claims carrying `via: web`.

A routine writing alone, posting to a channel (unattended; `person` is empty, because nobody asked):
```json
{"v":1,"server":"tools","place":"space","entry":"routine","attended":false,"person":{},
 "spaces":[{"name":"deals","standing":"member","settings":null}],
 "room":"C1","thread":null,"proof":{"kind":"gate_off","by":"routine","id":"<uuid>","op":"<digest>"},"reason":"room"}
```
A routine with no destination: `entry: "routine"`, `place: "private"`, `room: null`, claims
`room: "contained"`, `routine`, `rev`, `owner`. It posts nowhere.

A watch poll: `entry: "run"`, `attended: false`, placed where the watch reports (its room, or
its owner's DM).

A personal call (a person's own CLI key or hub sign-in): `entry: "handle"`, `place: "private"`,
`attended: true` (a person is waiting for the answer), `person.sub` set; only when a Space the
person belongs to lists the server. A write from here carries `proof: none` and is refused: no
card is shown in a person's own client.

## 4. Verification steps (every `tools/call`)

`daimon-door` makes step 1 in `Door.token` (which returns the verified `Identity`) and steps 2 to
5 in `Door.call` (which returns the verified call: the document as a typed, read-only `Audience`,
and the arguments the tool runs on). A refusal at step 1 is answered HTTP 401; a refusal at steps
2 to 5 is an error result of the call (HTTP 200, `isError: true`): the tool does not run.

1. Verify the JWT signature (EdDSA, Daimon's public key), `iss`, `aud`, `exp`, `iat` (a few
   seconds of leeway), the lifetime (at most 300 seconds), that `purpose` is absent (the erasure
   route takes only `purpose: "erasure"` and the MCP route refuses it), and that `jti` was not
   seen before (in the database every process shares). The `kid` in the header names one of the
   public keys the server holds; an unknown or missing `kid` is refused.
2. If `aud_sha` is in the token, take the string `params._meta["daimon/audience"]`, hash its
   UTF-8 bytes as received (SHA-256, base64url without padding), and compare to `aud_sha`. A
   mismatch refuses the call. Only then parse the string. Never re-serialise it.
3. Check `document.server` equals this server's relay name.
4. Check `spaces` in the token equals the names in `document.spaces`, `policy_rev` in the token
   equals the document's (a claim that is absent reads as null), and, when the token carries
   `sub`, that it is `document.person.sub`.
5. If the call is a write, check `proof` (section 5): the `daimon/arguments` string against
   `proof.op`, and run the tool on that string.
6. Use only the document. Never recompute a decision, never call Daimon to ask again, never
   read the room or the caller's own claims to widen it.

A call with no `aud_sha` (or a document with `place: "unknown"`) gets nothing that depends
on a place.

## 5. The `proof` kinds (in the document, inside the hash)

Only a write can carry anything but `none`. A read tool (section 7) always carries `none`.

A proof other than `none` also carries `op`, the operation digest. It binds the proof to the call
it was made for, so a proof copied onto other arguments is detected, and it names the exact text
of the arguments the person approved.

**The arguments string.** For a tool the entry lists in `writes` (not for a read: a read has
no proof to bind, and sending the text twice only makes every search call larger), Daimon sends the
call's arguments once more as ONE exact string in `params._meta["daimon/arguments"]`: compact
JSON in member order, no spaces, `ensure_ascii=false`, `{}` when there are none. It is sent with
every write call that carries a document, whatever its proof (a write with proof `none` also has
it, so a receiver reads every write the same way). Daimon removes any `daimon/arguments` a caller
put in `_meta` before setting its own.

```
op = base64url_no_padding( SHA-256( UTF-8 of
       "<relay name>\n<tool name>\n<arguments string>" ) )
```

`<relay name>` is the document's `server`; `<tool name>` is `params.name`; `<arguments string>`
is the `daimon/arguments` string exactly as received.

**What a receiver does with a write** (a tool of its own that writes, whatever the entry says; no
comparison between two copies of the arguments is made anywhere):

1. Require the string when the proof is anything but `none`. A missing or non-string value is
   refused.
2. Hash it as above and compare with `proof.op` in constant time. A mismatch is refused.
3. Parse it as JSON. Refuse it unless it is an object; a receiver should also refuse a repeated
   key and `NaN` or `Infinity`, which have no single meaning across languages.
4. RUN THE TOOL ON THE PARSED STRING. Whatever `params.arguments` held is replaced by it, before
   the tool's schema is checked and before the tool runs. The schema applies to the parsed string.
   The tool therefore acts on exactly the bytes the person approved, in any language. If
   `params.arguments` says something else (`{"n":true}` for the approved `{"n":1}`, an extra key)
   it is ignored; nothing is compared, so there is no equality rule that a language's number
   semantics could get wrong. A receiver in a language whose parser loses big integers parses
   with a type that keeps them.

A tool of the server may accept optional arguments of its own that Daimon does not know (for
example a choice among accounts). For a write they are part of the string, so the card shows them
like any argument and `op` covers them; changing one after approval changes the digest and the
call is refused.

A read tool is not touched: it runs on `params.arguments` and needs no string.

How this is done in FastMCP 3.2.4 (the installed version) with ordinary middleware, no body
wrapper. `FastMCP.call_tool` builds the middleware context from the request, `message=
CallToolRequestParams(name=name, arguments=arguments or {})` (`fastmcp/server/server.py:1186-1190`)
and runs the chain with `call_next=lambda context: self.call_tool(context.message.name,
context.message.arguments or {}, ...)` (`server.py:1194-1201`): the next step takes the arguments
from the context's message, so a middleware that passes `context.copy(message=...)` with other
arguments changes what the tool is called with (`MiddlewareContext.copy` is a dataclass
`replace`, `fastmcp/server/middleware/middleware.py:62-63`; `on_call_tool` is the hook,
`middleware.py:156-161`). Only after the chain does `call_tool` reach `tool._run(arguments or {},
...)` (`server.py:1240`), and the schema validation (`type_adapter.validate_python(arguments)`)
is inside the tool's `run` (`fastmcp/tools/function_tool.py:251,278`). So the replacement happens
before validation and before the tool. The request's `_meta` is read in the middleware
(`request_context.meta.model_extra`) as the audience already is.

| `kind` | Extra | Meaning |
|---|---|---|
| `none` | | Nobody approved this call. A server must refuse a write. |
| `card` | `id`, `op` | A person pressed Approve on a confirmation card that showed every argument of exactly this call, whole (same server, tool, arguments, person and agent), and for the run that showed the card, within minutes. Used once. The press is bound to the asking run (the turn that showed the card): a routine, or another turn of the same person, with identical arguments gets `none`. A call whose card cannot show every argument whole is refused before any card, so a `card` proof always means the person could read all of it. A proof carries no other field. A `card` proof is the only proof a tool in `needs_a_person` is ever accepted on. |
| `gate_off` | `id`, `by`, `op` | Nobody was asked. `by` is `operator` (the operator's older list of writes nobody watches; Daimon does not use that list for a server with a `door` block, and a receiver still reads the word), `rule` (an agent's allow rule), `admin` (an admin switched the card off) or `routine` (a run nobody watches writes alone on a server with a `door` block; see "Writes nobody watches"). One mapping serves both routes (a chat turn and the connector route). Where an admin switched Approvals off for the turn's place, both routes send `by` as `admin:<id>`, naming that admin. Absent `by` means not readable. A `gate_off` proof always carries `id`, on both routes. |

**A resumed session, and a retry after a press.** The press is bound to the turn's id (the run
that showed the card), not to the credential. A session resumed for the same turn gets a new
credential for the same turn id, so it still spends the press if it was not yet spent: the call
carries `card`. A new turn, a routine, or another run of the same person gets `none`, and leaves the
press in place for its own turn. A press is spent once, when Daimon builds the call's document (just before it sends), and it
expires after a few minutes; so any retry of a write whose document was already built (an answer
lost, a timeout, a refusal by the receiver) carries `none` and the person is asked again. A retry
after a failure before that point still has its press. A receiver does not see any of this: it sees
`card` or `none` and refuses a write on `none`.

A server accepts `gate_off` only when `by` is `operator`, `rule`, `admin`, `routine` or
`admin:<non-empty id>`; a missing or other `by` is read as `none`. A tool the server marks as
needing a person (the tools the entry lists in `door.tools.needs_a_person`) is accepted only with
a `card` proof: the receiver never accepts a `gate_off` of any `by` for it, whether or not a
person is there. `gate_off` by `routine` is accepted only when `attended` is false, in a place the
document names (not `unknown`), for a tool not on that list, whatever the `entry` (a routine, a
watch or workflow step, a wake's continuation in a chat thread). Daimon refuses such a call before
sending; the receiver refuses it too if it ever arrives.

`gate_off` is a different fact from `card`: a server may accept it, or may refuse it for
sensitive tools. Tool safety switched off for a whole agent is not recorded as `gate_off`.
A self-hosted agent that approves in its own process arrives as `none`, so a server refuses
its writes.

**What asks, and what never does.** One rule, one order, on every route: a chat turn, the
connector route used by Gemini, OpenAI and self-hosted agents, a workflow step, a routine, a wake.
In words: explicit restrictions always win, and a short list of changes always needs a person's
approval; other changes run alone in routines and ask in chat unless a saved rule allows them. One
decision function gives the answer (run, ask or refuse) and the reason that is signed as the proof;
both agent routes use that answer and neither decides again. First match wins:

1. An explicit "no": the operator's deny list, a rule that denies, a connector tool set to
   disabled.
2. A tool in `needs_a_person`. With nobody there: refused before anything is sent. With a person
   there: always the card and a fresh press on the exact call. No saved allow, no admin
   approvals-off setting, no operator list and no connector `auto` skips it, and the receiver
   accepts only a `card` proof for it.
3. An explicit "ask" (a rule that asks, a connector tool set to ask): asks in chat, refused in a
   run nobody watches, except a workflow send whose exact call a person approved, which that approval satisfies as a press does in chat; it never satisfies 1 or 2.
4. A tool in `reads` runs, with no card on any route.
5. A tool in `writes` with a person there: runs when a saved rule allows it (`gate_off` by
   `rule`), or when an admin switched Approvals off where the turn runs (`gate_off` by
   `admin:<id>`, on both routes, read for the turn's own place); otherwise a card.
6. A tool in `writes` that nobody watches (a routine, a workflow step, a wake, a watch that acts),
   on a server with a `door` block: runs alone (`gate_off` by `routine`). The operator's older
   `unattended_writes` list and the rule's "chat and routines" scope take no part there. A server
   without a `door` block keeps the older rules (the operator's list, or a rule with the "chat and
   routines" scope, allows it; else it is refused) and is sent no document.
7. A connector's default for tools it does not name is not a restriction on a `door` server (it
   tightens other servers as before); a tool it names explicitly as `disabled` or `ask` is.

A write on a door server asks on its one card on both routes. After the press, before the call is
sent, both routes read step 1 again through one function, from what is true then: a "no" added
while the card waited (an operator's deny, a rule that denies, a connector tool now disabled)
refuses the call, nothing is sent, and the card closes.

**The confirmation card, one description.** A write on an attached server is confirmed on one card
with these fields: `title` (the operator's question, or `Make a change in <display_name>?`),
`action`, `denied_action`, `consequence` (the lead line, with the can't-be-undone line when
`cannot_undo` names the tool) and `facts` (EVERY value of the call, whole). Its outcomes are four:
approved (the person pressed), denied, expired or stopped (a `none` proof, the write does not run),
and refused before any card (nothing is asked, nothing changes). Both routes, all chat apps and the
web app draw the same card, with every value on its face and nothing folded away, and the card stays
on screen after the answer, in every state (approved, cancelled, expired, making the change, done,
didn't work, couldn't confirm), with the same values. The fields and outcomes are frozen in
`confirmation-card.json` (section 11); the words of a line are not part of the contract, and a
change of words is recorded by writing the examples again.

**The operator's words** (`display_name`, `display`). A tool with an entry in `display` shows its
`question` and `button`, and every value under the plain label the operator gave it, or under its
path when it gave none. A tool with no entry shows "Make a change in <display_name>?" and every
value by its path. Display text comes only from the entry, never from the call or the server. After
the press the same card moves from Making the change to Done, Didn't work or Couldn't confirm, as
below. On the connector route the card moves on in Discord; in Slack, Teams and the web app it
still reads Approved.

**What a write came to, and what the card says after the press.** Every write is judged once, on both routes: not sent, or a 4xx answer or a redirect, is *didn't work* (nothing was made); sent and a 5xx, a timeout, a lost connection or an unreadable answer is *couldn't confirm* (the agent is told it may have gone through and not to repeat it); an answer is what it says. The outcome is recorded before the answer is returned, and the card, the agent's message and the "same write again" refusal all read that record. This holds for every kind of proof: a card, a rule, the operator or a routine. For an answer: a 2xx answer that is a result without `isError` is *done*; an `isError` result, a JSON-RPC error or a 4xx is *didn't work*. A result with `isError` that carries `result._meta["daimon/outcome"] = "unconfirmed"` is *couldn't confirm* (the server sent the write and cannot tell whether it was done); the card says "Couldn't confirm" and never "Didn't work", and Daimon does not offer to try again on its own. On every route, a write that was sent in this run and ended *couldn't confirm* is not sent again by itself, with a card or without one, whatever proof it would carry. The same operation means the same server, tool and exact arguments. The agent is told in plain words that it may have gone through and to check before trying again. On the chat route's relay, a write that was sent and got no usable answer is refused to the agent with the code `write_no_answer` (section 7); on the connector route the agent is given the same plain words as the result text. The mark is only ever on an error result of a write; any other value, and the mark on a result that is not an error or on a read, is read as no mark. Daimon removes the key before the agent sees the answer, on both routes; it is never shown as text. A server may add
`result._meta["daimon/link"]`, a string. Daimon shows it only on a *done* card, only if it passes
the entry's `result_link_prefixes` (a plain `https://` address that starts with a prefix as a
whole address part, with no space, control, hidden or non-ASCII character and no `@`, at most 500
characters), and only as a button labelled "Open it". The server does not see any of
this. Example: `card/result-link.json` (section 11).

**The `_meta` keys at a glance.** Into a call: `daimon/audience` (the signed document), `daimon/arguments`
(the exact argument string). Out of an answer: `daimon/withheld`
(something was left out for the asker; removed before the agent sees it), `daimon/link` (an address for
the Done card, an `Open it` button; left in the answer), `daimon/outcome` (`"unconfirmed"` on an error
result of a write: it may have happened; removed before the agent sees it).

**What the card shows.** The card for a write lists EVERY argument by its path
(`a.b[1].c`), in the order the call sends them. A string is shown as written; anything else is
shown as its JSON; a string that would read as another JSON value (a number, `true`, `false`,
`null`, a list, an object, a quote, or nothing) is shown in JSON quotes, so `"42"` and `42` read
differently. Multi-line text goes under its path with a mark on each line. The approved call is
bound to the exact arguments, including `origin_context_id`, so no argument is skipped. The card
is the same on both routes, on Discord, Slack, Teams and the web app, and its values stay on the
card after the answer. So a `card` proof means the person was shown each argument of this exact
call and pressed.

The card is refused, nothing is asked, nothing changes and the write never reaches the server,
and the agent is told why in plain words, when:

- a key or a value holds a hidden character: a control, zero-width, bidirectional, soft-hyphen
  or line-separator character;
- a key names a secret. A key is split into its words (on `_`, `-`, spaces, any other
  non-letter, and between a lower case letter or digit and a capital) and refused when a whole
  word is `token`, `secret`, `password`, `passwd`, `credential`, `credentials` or `authorization`,
  or two neighbouring words are `api key`, `private key` or `access key` (the joined spellings
  `apikey`, `privatekey`, `accesskey` count too). So `access_token`, `apiKey`, `client_secret`
  and `Password` are refused, while `max_tokens`, `tokens_used`, `tokenizer_note`, `secretary`
  and `id` and `*_id` keys are shown. Daimon never redacts: the card never hides a value and
  never puts a secret in a channel, so a call that carries a secret is refused and the agent is
  told to make the change at the service itself;
- the arguments nest deeper than 8 levels;
- the tool name is over 64 characters or outside `A-Z a-z 0-9 _ . -`, or the card's title (tool
  and server name) is over 150 characters;
- the whole is over 9,000 characters (8,000 for one value, 10,000 bytes in all). Discord continues a long card across up to six messages with the buttons on the last; Slack and Teams carry it in one card. The connector route has no continuation: its card, with every value written out on its face, must fit 2,800 characters, and a call whose complete card does not fit is declined there as on the chat route. There is no setting for this: a write that does not fit is refused, in plain words, before any card ("This is too long for an approval card to show in full, so nothing was asked and nothing changed. Send less in one call, or make the change at the service itself.").

**Line endings.** In a text VALUE (at any depth, never a key) every `\r\n` and every lone `\r` is
written as `\n`, once, before the card is drawn, the press is recorded and the call is signed and
sent, on the chat route and the connector route alike. The card, the digest in `proof.op` and the
`daimon/arguments` string the receiver runs are made from the same text, so the person approves
exactly what runs. A receiver must accept `\n` in a text. A lone `\r` is normalised rather than
refused: that removes the hidden-text risk (the shown text has no `\r` at all). A key with `\r`
is still refused (a hidden character).

A look-alike letter is shown as sent. A server that takes a secret as an argument must not
expect Daimon to redact it: Daimon refuses the call instead.

**Writes nobody watches.** A routine, a watch that acts, a workflow step, a wake and any other
headless run write on a server with a `door` block alone: no card, no approval, no waiting list
and no message to an admin. They take the same path as the order above, on every route (the
scheduler, watches, the connector route and the Managed Agents relay):

- Whether the entry lists the tool in `needs_a_person` is decided in step 2, on every route,
  before the operator's `unattended_writes` or an agent's allow rule could matter. A run nobody
  watches never makes such a write alone, whatever `gate_off.by` would have been.
- A run nobody watches may call any other write tool of a door server. The call goes out with
  `proof: {"kind":"gate_off","by":"routine","id":...,"op":...}` and the `daimon/arguments` string,
  like any write.
- For a listed tool Daimon refuses the call BEFORE anything is sent. The agent is told, in plain
  words: nothing changed; a routine cannot do this alone; leave what it prepared where people can
  see it, and a person can ask for it in chat, where the exact text is shown for them to approve.
  No card is made, no queue holds it. On the relay the refusal has the code `needs_a_person` (the
  body in section 7).
- The receiver never accepts a `gate_off` of any `by` for a tool it marks as needing a person,
  whoever is there, and accepts `by: "routine"` only for an unattended place and a tool not on
  that list. If a document for such a tool arrives, the receiver refuses it. Example:
  `routine-held-for-a-person` (section 11).
- On a server with a `door` block the operator's own unattended-writes list is not read, and an agent rule's "chat and routines" scope takes no part. Only an
  explicit restriction stops a routine's write: an operator `denied`, a rule that denies or asks,
  or a connector tool explicitly set to `disabled` or `ask`. The `needs_a_person` list stops it
  too. A connector's inherited default is not a restriction. A disabled tool stays refused. A
  server without a `door` block keeps the older rules (the operator's list, an agent's rule).
- A watch's report is read-only. A watch that acts starts an ordinary routine run and takes this
  path. A workflow's step that writes, with or without an agent, is such a run too, except that a send whose exact call a person approved in the workflow satisfies a rule or a connector setting that asks. A watch report on a Gemini or OpenAI agent does
  not exist: a watch cannot be created there.

Nothing the routine approval did remains: no `routine_approval` proof, no revision-bound
approval, no admin card or direct message. `rev` is still signed on a routine's call: it binds
the run to the place the routine was made for, not to an approval.

**Data model note.** Migration `0272_write_proof_result` adds the nullable columns `stage`,
`link` and `finished_at` to `write_proofs` (expand step: run it before the code that records
stages; it steps down and up again cleanly).

## 6. The withheld signal

When the entry sets `own_settings` (even empty), a tool that left something out of an answer shown in a shared
room can say so with `result._meta["daimon/withheld"] = {"count": 2, "kinds": ["record"]}`
(`count` a positive integer, up to 8 short `kinds`, each cut to 40 characters). Daimon
removes the key before the model sees the answer, notes (in Daimon's own `private_answer_notes`
table) only the room and the asker, never what, and the room then offers the asker a private
answer. The note is made only for a live person's turn in a shared room, and only when the
gate (section 7) lets the answer through. The server must send the signal on the same call
that left content out, and must not put the withheld content itself into the answer.

A tool answer may also carry a small `coverage` field: one outcome per source (searched, still
copying, not available with a reason, searched with limits). In a shared room it is made only
from what that room is shown and from facts about the workspace, never from `own` and never
naming the asker's own access; what the asker's own place would show beyond that is only the
`daimon/withheld` signal.

## 7. The release gate

The signal is read as a JSON answer or as a server-sent event stream whose lines end with LF,
CRLF or a lone CR.

For a tool the entry lists in `reads`, Daimon reads the whole answer, decides the
audience again under the policy lock with a fresh switch, and compares the whole document's
hash with what it sent. If they differ the answer is dropped and the caller gets a retryable
error: HTTP 503 with `retry-after: 1` and JSON-RPC error `-32003` with
`data: {"code": "answer_changed", "changed": false, "retryable": true, "reason": ...}` on the relay (example `card/dropped-read.json`); an `isError` text result on the
connector route. If the answer is over 16 MiB, a gated read gets a 502. A server must:

- be safe to call again (a dropped read is retried);
- list in `reads` only tools that change nothing;
- send the signal on the call that left content out.

Every tool is in `reads` or in `writes`. A tool in neither list is refused before it
is signed: HTTP 200 with the refusal body below, code `not_set_up` and
`data.reason: "tool_unclassified"`, logged once per tool; the server never hears of the call.
`tools/list` is not filtered, except for a person's own client (section 1).

**Checking a stored entry against the server.** `daimon mcp identity-check-tools` asks a door
server for its tools through the signed route discovery uses, and reads each tool's annotations
the way discovery does (the table in section 1), so preparing and checking never disagree:

- A tool the server advertises that is in neither list fails the check. It stays refused (above)
  until the entry is prepared again and its review stored.
- A listed tool the server does not advertise fails the check (stale): remove it on review.
- A listed tool whose annotations say the other class, or say read-only and destructive at once,
  fails the check. So does a stored read whose only declaration is `destructiveHint: true`.
- A listed tool with no `readOnlyHint` is named for review ("does not declare whether it only
  reads") and does not fail the check: the stored class decides, but it alone cannot establish
  what the implementation does. Preparing names the same tools in the same words.

The check reports; it never rewrites the stored block, and a live advertisement never changes
policy. It cannot stop a server from changing between two runs, so run it as part of every server
release, against the entry that release will be used with. The receiver still enforces each
operation's own rules. In particular, a server that turns a stored write into a tool that returns
data under the same name must not answer with that data until the entry is prepared again: Daimon
still treats the tool as a write, whose answer is delivered without the release gate.

The check also checks every watch poll against its entry: a poll at an entry with
`watch_claims` off (which would be signed as the agent alone and answered for an empty audience),
a poll of a tool outside `reads`, and a poll at an entry that does not exist.

A tool listed as a read never asks a person, wherever it is called from (section 5). A tool
moved from one list to the other is classified the new way from the next call.

A write's answer is always delivered, whatever moved, because dropping it after the write ran
makes the agent repeat the write. **So a write's answer must carry only a receipt** (ids,
status, an echo of the caller's own arguments), never data read from storage that the caller
could not read at this place. The gate does not check it.

The release gate reads the identity links again when it decides the second time, so a link
removed while a read runs drops that read's answer.

### Refusal bodies

Every refusal the relay makes is JSON-RPC: `{"jsonrpc":"2.0","id":..,"error":{"code":-32003,
"message":<plain sentence>,"data":{"code":<stable>,"changed":false}}}`, one per call id of a
batch. The sentence says in plain words what to do and, except for `write_no_answer`, that nothing changed. The stable codes are
`sign_in_needed`, `key_not_accepted`, `not_open_to_you`, `request_too_large`,
`request_unreadable`, `not_ready`, `server_unreachable`, `not_set_up`, `not_allowed_here`,
`change_needs_chat`, `needs_a_person`, `answer_changed`, `list_unreadable` and `write_no_answer`.
A retryable one (`answer_changed`, HTTP 503) also has `data.retryable: true`. `write_no_answer`
(HTTP 502) means a write was sent and no usable answer came back: `data.changed` is `null`, not
`false`, because it is not known; the sentence tells the agent the change may have gone through and
not to repeat it. "Nothing changed" holds for every code but this one. Examples:
`card/personal-write-refused.json`, `card/dropped-read.json`.

## 8. The erasure endpoint

With `erasure: true`, when a person is erased Daimon calls
`POST <origin of the server's url>/daimon/v1/erasure` (`ERASURE_PATH`).

Header `Authorization: Bearer <EdDSA JWT>` with `iss`, `aud`, `iat`, `exp` (120 s), `jti`
(single use), `purpose: "erasure"`, `op` (`preview` or `erase`) and `body_sha` (base64url
SHA-256 of the exact body bytes). Verify the signature, those claims, and that the body hash
matches before reading the body. `daimon-door`'s `Door.erasure` makes these checks and reads the
body; finding, counting and removing the person's rows, and answering a retry with its first
counts, are the server's.

```json
{"v":1,"op":"preview","request_id":"<uuid>",
 "person":{"account_id":"...","chat_users":[{"platform":"discord","workspace":"discord:<guild>","user_id":"..."}],
           "emails":["a@b.c"],"github_ids":["456"]}}
```
Answer `200 {"v":1,"op":"erase","erased":true,"counts":{"records":12}}`; a refusal is 401. A
preview answers `"erased": false` with what an erase would remove, and removes nothing.
`counts` is up to 64 kinds the server names, each a non-negative integer. It counts what the
server holds for the person and nothing a person signed in with. The server finds the person's
rows by `account_id` (the same id as `person.account`), by `chat_users` and by `emails`. A new erase request for a person already erased answers `erased: true`
and every count 0; it is not an error. A retry of the same erase answers the first counts (below).

Retry rules, on Daimon's side:

- Any answer that is not a `200` with counts is not a confirmation. A refusal (a 4xx other
  than 408/425/429, a body Daimon cannot read, or `erased` not true on an erase) is final for
  that attempt and is not retried at once. A 5xx, 408, 425, 429 or a network error is
  retried up to 4 times in one request, pausing 1, 2, 4 seconds (exponential backoff, Daimon's
  side).
- A server that has not confirmed leaves a work item in Daimon's `erasure_work` table (the
  person's ids, the servers still to confirm, the number of attempts). Nothing is deleted in
  Daimon meanwhile. The scheduler asks each unconfirmed server again, pausing 1 minute,
  doubling to a most of one hour, until it confirms. A server that confirmed is not asked
  again.
- The local purge runs only when every server has confirmed. Then the work item, which is
  the only copy of the ids, is deleted.
- Each waiting obligation is `{server, url, audience}` at the time the item was made, not just
  a name. A renamed server with the same audience and URL origin still matches. A server
  removed from the configuration, or changed to another audience or origin, is NOT dropped and
  does not complete the item: the obligation stays pending and Daimon logs
  `erasure_queue.orphaned` at error level on every pass. The operator sees them with
  `daimon mcp identity-erasure-pending` (exit 1 if any). The item completes only when the
  server confirms, or when an operator records an acknowledgement:
  `daimon mcp identity-erasure-acknowledge <account_id> <server> --by <who> --reason <why>`,
  which is kept on the item and logged.
- While an erasure item exists for an account, Daimon refuses to add any new identity link or
  sign-in tie for it, and the account is the agent alone for EVERY signed server, with or without
  the document: the document names nobody and carries no links, and the token carries no `sub`,
  `channel`, `msg`, `room`, `routine`, `wake`, `watch`, `owner` or `via` (and a server that takes
  the older requester fields in the body gets none). One classification governs both
  (`audience_signing.alone`).
- Every erasure request, preview or erase, carries a non-empty `request_id`; a server refuses a
  request without one. Every attempt of one erase carries the same `request_id`, the id of the
  waiting work item, so a server can tell a retry from a new request. A preview is a separate,
  read-only request made before the erase, with its own `request_id`, and a server never
  remembers it.
- The server must make the erase idempotent, in two different ways. A RETRY of the same erase
  (the same `request_id`) answers the first attempt's counts and removes nothing more. Only a
  NEW request (a new `request_id`) for a person already erased answers `erased: true` with every
  count 0.
- Daimon tells apart, in its own words, a preview that failed (nothing was deleted) from a
  deletion that was accepted and is still waiting.

## 9. What a server must NOT assume

- That Spaces is on. A closed document with `spaces_not_on` is normal; serve only what needs
  no place.
- That `attended` means a card can be pressed. It means a person is waiting for the answer;
  `proof` says whether this call was approved.
- That a person is present. A routine, watch, timer or continuation has `attended: false`
  and often no `sub`. `owner` is who receives the result, not who may read.
- That `person` is who owns the run. A run in a shared room, a continuation and an unplaced call
  name nobody.
- That a missing `proof` means a card. Only `kind` says what happened, and `none` means
  refuse the write.
- That `settings` is for the whole call. It is the block of one Space; read the Space list.
- That the document is valid because it is well-formed. Only the `aud_sha` match makes it
  Daimon's.
- That a press made for one run can be spent by another: it is bound to the run that asked.
- That `params.arguments` of a write is what runs. It is replaced by the signed `daimon/arguments`
  string (section 5).
- That a document made for one call fits another: the hash covers the proof, so a swapped
  proof fails.
- That a `reason` string other than `spaces_not_on` is stable.
- That the person saw anything beyond the card. The card is a text rendering of the call's
  arguments in a chat app's limits; it is not what the tool will do with them. A call that does
  not fit is refused before any card, so a `card` proof means every argument was on it.
- That a call Daimon refused for its card ever reached approval: no proof exists for it.
- That Daimon redacts a secret in a door server's call. It refuses the call instead.
- That a routine's write was approved by anyone: `gate_off` by `routine` means nobody was asked.
  A server marks the tools that need a person itself and accepts only a `card` proof for them,
  whatever `by` says and whoever is there.
- That a person's own client can list or run a write: it sees reads only.
- That a person's own CLI key and a hub sign-in can be told apart: both are `via: personal`.
- That the read and write lists are the server's own claim: they are the operator's
  classification, kept in Daimon's settings.
- That a read is delivered the first time. It may be dropped and retried.
- That a write is gated, or that a dropped answer means it did not run. A write's answer
  always arrives, so a write must be safe to run once and not be repeated by a retry.
- That the signal removes anything from the answer on the server's side. Daimon removes the
  key; the server must not rely on that to hide content.
- That Daimon will call erasure for a person it never saw: the body names the ids Daimon
  held.
- That a `v` it does not know, or a field it does not know under `v: 1`, may be guessed at: an
  unknown `v` is closed; an unknown field is ignored.
- That the CLI, web app or routine panels decide what a call may read. Daimon decides, in one
  place, and the document is the decision.

## 10. The proof table, as a server must read it

| `kind` | `by` | A write is |
|---|---|---|
| `card` | | run, on a tool of any kind |
| `gate_off` | `operator`, `rule`, `admin`, `admin:<id>` | run only for a tool the server does not mark as needing a person |
| `gate_off` | `routine` | run only when `attended` is false (any `entry`), in a place the document names, and a tool the server does not mark as needing a person |
| `gate_off` | missing or any other | refused (read as `none`) |
| `none` | | refused |

A token id seen twice, a `kid` the server does not hold, a `v` it does not know, and a document
whose hash is not the token's, are each refused at the door (the last two read the document as
closed or refuse the call; section 3 says which).

## 11. The recorded examples

The examples are files in `daimon/testing/door_fixtures/` (the card, which is no request, in its `card/` folder) (the public ones, for a made-up server
`acme-records` with the tools `records_search`, `records_add` and `records_publish`). Daimon's own sender code makes
every one of them from fixed inputs (one signing key, one clock, one token id each), and a test
makes each again and compares it with the recorded file byte for byte. Each file holds how to
replay it (`public_key_pem`, `issuer`, `audience`, `server_name`, `verify_at`, `path`, `token`,
`claims`, `document`, `request_body`) and what the receiver must do (`expected`). The tests of
`daimon-door` replay every request example through the package and hold it to each expectation. A refusal's `expected` also records WHERE it happens (`stage`: `door` is the HTTP 401 before any tool, `document` the refusal of the signed document, `approval` the write gate), `vendor_calls: 0` (a refused call reaches no vendor), and, in a set made for one server, the exact sentence it says (`reason`). A receiver needs no table of its own.

`room-search`, `dm-search`, `dm-search-slack` (carries `private`), `closed-switch-off`, `agent-chat` (reads); `write-card`, `write-none`,
`gate-off-operator`, `gate-off-without-by`, `routine-write-alone`, `wake-write-alone` (a wake's continuation in a chat thread: `entry` `turn`, `attended` false; accepted),
`routine-held-for-a-person` (a routine's write of a tool the receiver marks as needing a person: refused), `operator-held-for-a-person` (the same tool with `gate_off` by `operator` in an unattended place: refused, whatever `by` says); `tampered-document`,
`document-as-object`, `write-card-other-arguments`, `write-card-arguments-member-differs`,
`another-server-name`, `unknown-version`, `wrong-key-id`; `erasure-preview`, `erasure-erase`;
`confirmation-card`. Four more are no request to the receiver and live in `card/`: `confirmation-card` (the card, the line-endings rule and what draws none), `result-link` (how each kind of answer is judged and when a link is shown, under and outside the prefixes), `personal-write-refused` (the plain body a person's own client gets) and `dropped-read` (the retryable refusal of a read whose answer was dropped: HTTP 503, `retry-after: 1`, JSON-RPC `-32003`, `data.code` `answer_changed`). A replayed token id is the same token sent twice: any example's token, sent a
second time, is refused.

A test (`test_door_contract_fields.py`) fails when the fields this contract lists (the document
table in section 3, the claims table in section 2, the proof kinds in section 5, the settings
tables in section 1) and the fields the examples use differ.

The frozen copy of this contract in the public repository is `daimon/testing/door_fixtures/CONTRACT.md`
beside the recorded examples; the test reads that file, so a change to the contract is made there,
in the same change as the code.

## 12. What an operator and a client author see (no wire change)

- **The coding-tool entry point.** A person's own coding tool is connected from an agent's
  Details, under the existing "Use from your coding tools". An ordinary member is given "Search
  company data" straight away when the deployment has a server a person's own client can reach; an
  admin or an agent's owner chooses between "Chat with this agent" and "Search company data". There is no separate button, and no text says "Connect my
  coding tool". Two hub tools do the work, whatever the entry point is: `my_coding_tool_connections`
  (the address of each company-data server the person's groups open to them, and a ready
  configuration for Claude Code and Cursor; it holds no secret) and `check_my_coding_tool` (a
  plain-words check of the connection).
- **The installation sequence.** (1) `daimon mcp identity-keygen`, and the public key goes to
  the server (`daimon mcp identity-public-key` prints it again). (2) The server starts holding it,
  each tool carrying `readOnlyHint`. (3) The operator runs `daimon mcp identity-entry` on the
  small entry: the name, the address and the entry's own fields (`workspaces`, `personal_claims`,
  `channel_scoped`). Daimon reads the server's tools and prints the review (section 1). A tool
  that declares nothing, and every change that must always wait for a person
  (`needs_a_person`), is listed in the input and the command run again; a tool whose
  annotations are wrong is fixed at the server. (4) The printed line is
  stored and the services restarted. (5) A Space lists the server and Spaces is On. (6)
  `daimon mcp identity-check` proves a read; `daimon mcp identity-check-tools` runs with every
  server release. A server that prints its own complete block may give it as the input instead
  (section 1); an installation with no access to the server runs `--offline` and gives `reads`
  and `writes`. Example:
  `{"name": "acme-records", "url": "https://records.example/mcp", "workspaces": ["discord:<guild id>"],
  "door": {"tools": {"needs_a_person": ["records_publish"]}}}` asks the server, classifies
  `records_search` as a read and the other two as writes from their annotations, and keeps
  `records_publish` for a person.
- **Operator commands.** `daimon mcp identity-entry FILE [--offline]` prepares the entry from its
  input (section 1), prints the review on standard error, binds it to the deployment's one chat
  workspace when it names none (with none or several it refuses), merges it into
  `DAIMON_MCP_IDENTITY__SERVERS` and prints the setting and the public key. `daimon mcp
  identity-check --server NAME --account ID [--tool T] [--arguments JSON]` signs a real private
  read as that person and sends it, and says which step failed. It signs the read as a direct
  message in chat and, when the entry has `personal_claims`, as the person's own coding tool
  too: the check follows the entry, with no second choice. `daimon mcp identity-check-tools
  [--server NAME] [--url U]` prints `checked N tools` and fails when the server is absent, has no
  door, points elsewhere or advertises no tool (or a tool in neither list, a listed tool it does
  not advertise, or a tool whose annotations say otherwise than the block, section 7); a listed
  tool with no `readOnlyHint` is named for review. `daimon mcp
  identity-public-key` prints every key to give the receivers (section 2). `daimon mcp
  identity-erasure-pending` lists every waiting deletion with its next action. `daimon cutover`
  fails on an unknown workspace id, an unknown `--server` or `--to` entry, and a swap that found no
  agent attaching the old name; where the deployment has only one workspace or one server, the
  commands use it and ask only when there is none or several. `daimon spaces convert FILE
  [--server NAME]` moves a Space's old settings (`meetings`, `drive`, `integrations`) into the named server's block. `daimon features set` refuses a `--tier` that does not match the
  place options. `daimon spaces check` warns about a Space attaching a server name that has no
  entry.
- **The switch-day order for routines.** Reword the routines' old tool names (`daimon cutover
  reword scan`, then `install`) and run the links import. The reword has no way back, and its scan
  lists each routine that will need a person and each watch with its owner. There is no approvals
  import: a routine's next scheduled run writes alone, under the rule in section 5.
- **The receiver package.** `daimon-door`, installed from the Daimon repository at one commit
  (`pip install "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"`);
  its only dependency is PyJWT. Its common
  path is one class, `Door`, built with the server's name, Daimon's keys, the token-id store and
  the server's `writes` and `needs_a_person`, and two calls: `token` (every request; the verified
  `Identity`) and `call` (every `tools/call`; the verified `Call`, its `Audience` and the
  arguments to run on), plus `erasure`. The read-only result types are `Audience`, `Space`,
  `Person`, `Proof`, `Own`, `Private` and `Erasure`. `Refused` carries a stable `code` and the
  `stage` it happens at (`door`, `document` or `approval`). Lower level: `Door.audience` and
  `Door.write` (the two halves of `call`), `Audience.read` (a document read without its token),
  `accepts` (the table of section 10) and `Refused.of_proof`. Also `key_id`, `write_result`,
  `UNCONFIRMED`, and the token-id store `SpentIds` (`MemorySpentIds` is for tests). `Door` gives
  the store each id with `retain_until`, the last second its token could be accepted; the store
  keeps it at least that long, in one shared table, with one atomic insert (`INSERT ... ON
  CONFLICT (id) DO NOTHING RETURNING id`; a row back is the first use). Docs:
  `docs/door-package.md`.
- **Versions of the package.** `daimon-door` is released on its own version, apart from
  Daimon's, and each release names the contract versions it reads. The wire's version (the
  document's `v`, this contract's) is independent of the package's: a package release that
  changes no wire field keeps `v`. The private repository pins an exact release, or before a
  release one immutable commit, never a branch or a range. Before that pin moves, both
  repositories' contract checks run against the release candidate as an installed wheel: Daimon's
  replay of the recorded examples through the package, and the data server's
  (`tests/test_contract_fixtures.py`). This is the rule; the release steps that run it are not
  built yet.
- **The example server.** `docs/examples/signed_server.py` in the Daimon repository is a runnable
  server built on `daimon-door`, which makes every check of sections 4, 5 and 10. What it holds
  itself is what a server writes: its tools, each carrying `readOnlyHint`, the writes that need a
  person, its rule for what a Space opens, and a receipt as a write's answer. Its `request`
  prints only what a person types for `daimon mcp identity-entry`: the name, the address, and
  the workspace and coding-tool choice when given. `docs/examples/fastmcp_server.py` makes the
  same two calls inside FastMCP (`behind_the_door`: its bearer check and one middleware), for a
  server built on that framework; the package itself does not depend on FastMCP.
