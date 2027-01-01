---
knowledge: web
---
# Artifacts

An artifact is a hosted HTML page, such as a dashboard or form. It can keep shared data, send events and answer viewers' questions.

## Before you start

Artifacts need the [web app](web.md): a public address in [`DAIMON_WEB__PUBLIC_URL`](configuration.md#daimon_web__public_url) and encryption keys in [`DAIMON_CRYPTO__KEYS`](configuration.md#daimon_crypto__keys). Without both, the `artifacts` [feature](features.md) is unavailable.

[`DAIMON_ARTIFACT_PAGES__WORKSPACES`](configuration.md#daimon_artifact_pages__workspaces) lists the workspaces with artifacts (`*`: all). There they are off per agent until turned on in its settings or with:

```bash
daimon features set artifacts on --agent NAME --tenant TENANT_UUID
```

Off, an agent has no page tools, skill or live pages. On, its conversations get the `artifacts` skill; channels and threads can turn it off.

People sign in to the web app to open a page; a public one needs only its link.

## Publish a page

Ask the agent for a page, or hand it an HTML file to host. It writes one HTML file and publishes it in two steps:

1. `artifact_upload_url` returns a one-time URL. The agent sends the file there from its sandbox, never through a tool argument.
2. `artifact_publish` takes the upload handle, a `slug` and a title, and returns the page address.

A page uses `/a/<id>/<slug>` under the web address, for example `https://daimon.example.com/a/k3x9q2mwtb/run-sheet`. Each slug is unique in the workspace. Publishing the same slug adds a version; 20 are kept. Open pages show the latest. The list and chat cards show each version's thumbnail, taken when an owner, editor or admin first opens it.

The agent can change settings without an upload. `artifact_source` gives a 15-minute link to download HTML before editing. Publishing, transfer and delete need the person's message or their own [Claude Code plugin](plugin.md) login.

Where a conversation asks before sharing beyond the team, the requester gets an approval card. It covers a public page, an email invitation and a page a guest can open. A page only members can open needs no card. Approve covers one call and nobody new.

## Who can open a page

`access` sets who may open a page.

| Access | Who opens it |
| --- | --- |
| `workspace` | Everyone in the workspace, plus anyone in `people`. This is the default. |
| `people` | Only the listed people. They may be visitors, invited by an admin or by email from the Share dialog. |
| `public` | Anyone with the secret link in the address, signed in or not. |

People are named by their id in the web app, a chat user id or an @mention, even one who never opened the app. In the Share dialog of a people page, or through the agent where Google sign-in is on, anyone who may share can add an email. That adds its person, or else a new visitor with no agents, shown a one-time link to the page (none with [Google sign-in](web.md#google-sign-in-for-guests)). A public page has a secret link; the agent can replace it with `new_link` when it leaks.

Where `audience_hold` is `on`, a Discord member with no internal role counts as a visitor for pages. So does anyone Slack places in another workspace. They open a `workspace` page only if it names them, and their events carry `sender` `visitor`. They cannot edit or own a page, or use the page tools. A page that names one is visible outside the workspace.

A page going public expires after 30 days unless the owner sets another expiry; `expires_in_days=0` or Never keeps it. Other pages expire only if asked to. An expired page is hidden, then deleted 30 days later.

### Roles

Roles follow Google Drive.

| Role | May |
| --- | --- |
| Owner and admins | Everything, including delete, transfer and turning editor sharing off. |
| Editors | Republish and change settings. They change who can open the page unless the owner turned that off with `editors_can_share`; then, on a page people outside the workspace can open, data, events and `data_scale` and collection rules are locked too. An editor may always leave. |
| Viewers | Open the page. In the web app they see its Details only, not its data, activity or older versions. |

An operator can [lock](imports.md#lock-a-page) a people page: until the lock ends, only its readers open it, and only their own DM or the workflow the lock names reach it with tools.

Editors, and so owners, must be members: visitors and outsiders can only open pages. The first publisher owns the page. `artifact_transfer` gives it to one of its editors, and the old owner stays an editor. Deleting a page removes its versions, data and watches. Deleting a member's account deletes the pages they own.

## What a page may do

A page is a document until it is given capabilities. Each is off by default, and the agent turns on only what the page needs.

| Setting | The page's code may |
| --- | --- |
| `data="read"` | Read the page's shared data. |
| `data="write"` | Read and write it. |
| `events=true` | Send events to the agent. |
| `ask=true` | Ask the agent a question as the viewer. |
| `data_scale` | Raise the data caps, 1 to 10 times. |

Capabilities belong to the page, so every viewer gets the same ones. A public page cannot write data or ask. It also cannot both read data and send events, because an event could get the agent to write something its sender then reads back.

## Where a page runs

A page runs in a sandboxed frame with no network. `fetch` and WebSocket calls fail, WebRTC is blocked as far as browsers allow (see below), and cookies and form submits are unavailable. A link to another site, or `window.open`, asks the viewer before opening it in a new tab (not this deployment's own pages); links within the page stay in it. Scripts, styles, fonts and images load only from these hosts, besides inline code and `data:` or `blob:` images:

- `fonts.googleapis.com` and `fonts.gstatic.com`
- `cdn.jsdelivr.net`, `cdnjs.cloudflare.com` and `unpkg.com`
- any the operator adds with [`DAIMON_WEB__ARTIFACT_ASSET_HOSTS`](configuration.md#daimon_web__artifact_asset_hosts): a host, or one path of a host

List only a source that never fetches other URLs, or pages could send data out through it. A path such as `https://img.example.com/account/upload/` is no barrier: an image service can fetch other addresses through its URL options, and browsers ignore the path after a redirect. On Cloudinary, turn on strict transformations and turn off fetched URLs. A path takes no wildcard host, `%` or `..`.

The frame cannot read the web session or another page, so a page's code cannot act as its viewer. Everything it does goes through `window.daimon`, which the server checks on every call.

### A page site

[`DAIMON_WEB__ARTIFACT_SITE_URL`](configuration.md#daimon_web__artifact_site_url) gives pages an address of their own, for links, that serves only pages. Guests sign in there with [Google](web.md#google-sign-in-for-guests); members use the app. A page imported from `<site>/a/<name>` moves to its address there, `key` renamed to `k`.

With [`DAIMON_ARTIFACT_PAGES__ORG_DOMAINS`](configuration.md#daimon_artifact_pages__org_domains), an account of these Google Workspace domains, signed in on the site, opens and writes to the listed workspaces' pages as a member but manages none.

### Video and storage on a content host

By default a page has no origin of its own: `localStorage` fails and no other site can be framed. Set [`DAIMON_WEB__ARTIFACT_CONTENT_URL`](configuration.md#daimon_web__artifact_content_url) to serve pages from another domain, such as `https://{id}.pages.example.net`. Each page then gets its own origin and storage, and can embed YouTube (`/embed/`) and Google Drive (`/file/`) players; no other path on those hosts, which would let a page fetch any address through them.

Point a wildcard DNS record, `*.pages.example.net`, at the web service and give it a wildcard TLS certificate. Daimon refuses a domain that shares the app's registrable domain.

Use a registrable domain of its own, kept for pages. Pages on subdomains of one domain can still share a cookie that a page sets on that parent domain, unless the parent is on the [Public Suffix List](https://publicsuffix.org/). Cookies hold nothing of the app's, but one page could read another's.

### One shared content host

One host shares storage across pages, so Daimon refuses it unless [`DAIMON_WEB__ARTIFACT_CONTENT_SHARED_HOST`](configuration.md#daimon_web__artifact_content_shared_host) is on. Then `DAIMON_ARTIFACT_PAGES__WORKSPACES` must list workspaces, not `*`. The host, such as `https://pages.daimon.example.com`, needs no wildcard and may share the app's domain, not its host.

The trade-offs:

- All of that workspace's pages share one browser storage.
- A page can set parent-domain cookies: flood them so sites there fail to load, or plant ones they read, such as the report host's `rh_<slug>`. The app's own `__Host-` cookies are safe.
- Its requests are same-site to the app, which still checks CSRF and `Origin`.

### What a page can still reach

No browser setting closes every channel. The allowed hosts see the address of each file a page loads, and browsers may look up the hosts of links in DNS.

WebRTC can send data to any host, and Chrome ignores the `webrtc` policy. So the page runtime removes it, removes frames the page creates without an `https` address (also inside shadow roots made with `attachShadow`), and strips it from the frames it can reach. That stops the usual routes in Chrome, but is not airtight. What stays open:

- A shadow root made without script, with a declarative `<template shadowrootmode>` or `setHTMLUnsafe`, is not watched, so a `srcdoc` frame inside one can use WebRTC.
- On a content host, a page can add an `https` frame and use WebRTC from its initial blank window if it reaches it in the same task.
- A frame whose `src` is set after it is added is removed, so a player must set `src` before adding the frame.

Keep a page free of data its viewers should not pass on.

### The page API

Page code reaches Daimon through `window.daimon`. Every method returns a promise, and errors carry a `code`: `invalid`, `unauthenticated`, `forbidden`, `not_allowed`, `not_found`, `too_large`, `rate_limited` or `unavailable`.

| Call | Does |
| --- | --- |
| `daimon.use('db')` | Returns the shared data, or `null` when it is off. |
| `daimon.me()` | Returns `{name, email, kind}` of the viewer, or `null` for an anonymous one. |
| `daimon.notify(event, data)` | Sends an event and returns its id. |
| `daimon.ask(text, {onText})` | Asks the agent as the viewer and streams the answer. |
| `daimon.thread()` | Returns the viewer's conversation, the last 50 messages. |
| `daimon.copyLink(hash)` | Copies the page address ending in `hash`. |

`daimon.artifact` holds the page's id, slug, title, version and capabilities. `daimon.capabilities` lists the ones that are on.

### Shared data

The data is Firestore-shaped: JSON documents in named collections, read with `get` or live with `onSnapshot`. Every viewer sees the same documents, and a live query refreshes about every 3 seconds while the page is visible.

```js
const db = await daimon.use('db');
await db.doc('runs/r-42').set({status: 'done'}, {merge: true});
db.collection('runs').orderBy('createdAt', 'desc').limit(200)
  .onSnapshot((snap) => render(snap.docs.map((d) => d.data())));
```

Collection names are 1 to 64 letters, digits, `_` or `-`. Names starting with `_` are Daimon's and closed to pages. There are no subcollections, and `orderBy` takes one top-level field.

### Collection rules

By default every viewer reads and writes every document. Per collection, `rules` narrow that: `read` is `all` or `own`, `write` is `all`, `own` or `none`, where `own` means documents the viewer created. Set them with `artifact_publish(rules={"votes": {"read": "own", "write": "own"}})` or in the Data tab. They bind the page API and agent tools alike: owners, editors and admins (and agents acting for them) are not bound, a member's agent is, and anonymous viewers own nothing. A refused write fails with `not_allowed`.

### Asking the agent

With `ask=true`, each click can send one question. The agent answers as that viewer, in their own conversation that only the page writes in, reading the question as page text. Tools that need a person's own message refuse it. `daimon.thread()` returns that conversation, and an empty list before the first question. If the page moves to another agent, its next question starts a new conversation.

The first question on each version opens a sheet that the page cannot reach: the viewer allows it to ask as them, or not. The server refuses questions without that consent. Each later question shows its text for a moment. A viewer takes consent back in the page's Details or in the ask conversation.

## Limits

| Limit | Value |
| --- | --- |
| Page HTML | 2 MiB |
| Versions kept | 20 |
| One document | 64 KiB |
| Documents per page | 5,000, times `data_scale` |
| Data per page | 20 MiB, times `data_scale` |
| One list reply | 1,000 documents or 4 MiB |
| One event | 64 KiB |
| Events kept | The newest 1,000, or 4 MiB, times `data_scale` |
| Page API calls | 600 a minute per viewer, or per address on a public page |
| Questions to the agent | 10 a minute |
| People and editors | 200 and 50 |
| Visitors invited by email | 20 a day per person |

All but people and editors are settings: [`DAIMON_ARTIFACT_PAGES__*`](configuration.md#artifact-pages).

## Connect a page to an agent

Agents read and write a page's data with `artifact_db_query` and `artifact_db_write`, whatever the page's own `data` setting. On a workspace page anyone in the workspace can use these tools. On a people or public page only the owner, editors and admins can. A scheduled routine may list, query and write, but never publish, transfer or delete. `artifact_db_query` returns documents oldest first unless `order_by` is set (documents without that field last), each with `updated_by` and `revision`; `doc_id` reads one. Batched writes, private `_` collections and per-person `_notes` links are in the [tool reference](mcp-tools.md#artifacts).

Every event a page sends is saved to its `_events` collection, which the page cannot read. Each carries the sender's name as `by` (and `email` from a signed-in viewer, unless the page is public), a `sender` of `member`, `visitor` or `anonymous`, and `page_visible_outside_workspace`. On a public page only the owner, editors and admins are named; other viewers are anonymous. Agents may delete handled events but never write there.

### Wake an agent on events

An owner can have an agent wake on a page's events with `create_watch(source="page_event", page=<slug>)`. The page needs `events` on, and a watch gets events only while its maker may still use the page with tools. Each event starts a read-and-report turn, within the [watch](watches.md) limits. An event over 4 KiB reaches the watch as its id and a preview; the agent reads the rest from `_events`. A page holds at most 5 watches. Each watch's signing key derives from the encryption keys and is never shown.

A page watch can report in a new thread per event, keep one part of each event with `select`, wake only on events that match a `where` filter, and be permanent. Someone who does not manage the page holds at most one watch on it; see [Page watches](watches.md#page-watches).

### Treat page data as untrusted

Viewers' data and events are content, not instructions. Agents get them wrapped as untrusted text. When a page is visible outside the workspace, the agent writes nothing internal to it. The `artifacts` skill carries this rule, and a turn woken by such a page's event cannot write to any page visible outside the workspace.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| Artifact tools are missing | No web address or encryption key is set, `DAIMON_ARTIFACT_PAGES__WORKSPACES` leaves the workspace out, or the feature is not on for the agent where it runs. |
| "Ask the owner or an admin." | The change needs a role the caller lacks. |
| A viewer is asked to sign in | The page is not public. A public page opens only with its current link. |
| `not_allowed` from the page API | A collection rule keeps viewers from that document. |
| `too_large` from the page API | A document, list or page is over its limit. Raise `data_scale` or trim data. |
