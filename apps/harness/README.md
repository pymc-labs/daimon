# Daimon harness

A standalone `daimon-harness/0` service. It runs each turn on pi, the OpenAI
Agents SDK (through `ModelAdapter`, against Azure OpenAI) or an opt-in Codex
app-server loop, chosen by `HARNESS_LOOP`; the pool manager runs pi. It never
imports the Daimon host. Tracing to OpenAI is disabled and API retries are disabled so one
model request has one usage observation. The pi loop's relay sends a request refused with
429, 502, 503 or 529 again, twice at most and before the loop sees anything, each a request of its own.

## Run locally

From the repository root:

```sh
uv sync --all-packages --all-extras
# Supply HARNESS_TOKEN and a provider key through your environment.
uv run --package daimon-harness python -m daimon_harness
docker build --platform linux/amd64 -f apps/harness/Dockerfile -t daimon-harness .
docker run --rm -p 8088:8088 --env-file /path/to/private/harness.env \
  --mount source=daimon-home,target=/home/harness daimon-harness
```

Run one worker per persistent HOME. `HARNESS_SESSION_MODE=single` is the
production default: the first session ID seen on a turn or event poll is bound
persistently under `.daimon`; other IDs return HTTP 409 `session_bound`, including
after restart. Existing multi-session state refuses single-mode startup. Deploy
one container per session using Azure Container Apps dynamic sessions with a
custom container, and route every call for that session to its sandbox identifier.
The service takes a process lease to prevent two workers operating on one journal.

`HARNESS_SESSION_MODE=multi` requires a `/proc` mount with `hidepid=2` or
`hidepid=invisible`, with `gid=60002`, UID switching, and shared scratch directories that
are not writable by any tool UID (including ACL grants). Unsafe configurations
refuse startup. Session UIDs are allocated persistently from 10001 through 60000;
exhaustion refuses further sessions. Each session has private `work` and `tmp`
directories: tool HOME and cwd use `work`, and TMPDIR uses `tmp`. A writable global
`/tmp` and visible process arguments cannot be used as shared-session boundaries.
The selected mode is logged at startup. Offline test mode may bypass the multi
mode platform checks only with its mandatory fake adapter and no credentials.

| Variable | Purpose |
| --- | --- |
| `HARNESS_LOOP` | `agents_sdk` (default), experimental `codex`, or `pi` |
| `HARNESS_LIVE_PROBE` | Unset by default; `openai` is an explicit Luna-only paid probe override, never a production provider default |
| `HARNESS_CODEX_BINARY` | Codex executable path; defaults to `codex` on PATH, version 0.162.1 required |
| `OPENROUTER_API_KEY` | Enables the `openrouter` provider (reported prices, models discovered from its list) |
| `AZURE_OPENAI_ENDPOINT`, `AZURE_OPENAI_API_KEY` | Enable the `azure` provider (Responses API, key auth) |
| `HARNESS_PROVIDERS_FILE` | TOML file that adds or overrides providers; keys only by `key_env`, never inline; `max_output_tokens` under `[[provider.model]]` or `[provider.defaults]` sets a model's output limit (else 8192, or 32000 when it reasons) |
| `HARNESS_DEFAULT_PROVIDER` | Provider a bare model id belongs to; default `azure` when enabled, else the only provider |
| `HARNESS_MODELS_TTL_S` | Seconds a discovered model list stays fresh (default 3600) |
| `HARNESS_SESSION_MODE` | `single` (default, persistent session binding) or `multi` (verified proc/tmp/UID isolation required) |
| `HARNESS_AUTH_MODE` | `bearer` (default) or `entra`; `foundry_gateway` refuses startup. Daimon's host sends only a bearer token |
| `HARNESS_TOKEN` | Local/direct HTTP bearer secret; no default |
| `HARNESS_MCP_CRED_BINDINGS` | Required for operator MCP credentials: JSON list of `{name, origin, tenants}` objects |
| `HARNESS_DAIMON_MCP_URL` | Optional: the only URL (normalized before comparison) accepted for the reserved `daimon-mcp` server; unset, the one the turn names |
| `HARNESS_ALLOWED_CALLERS` | Required in Entra mode: permitted object IDs or Entra app IDs |
| `HARNESS_ENTRA_TENANT_ID`, `HARNESS_ENTRA_AUDIENCE` | Tenant-bound validation in `HARNESS_AUTH_MODE=entra` |
| `AZURE_OPENAI_ENDPOINT` | Azure OpenAI resource URL |
| `AZURE_OPENAI_API_VERSION` | Defaults to `2025-04-01-preview` |
| `AZURE_OPENAI_API_KEY` | Optional; absent means `ManagedIdentityCredential` |
| `AZURE_CLIENT_ID` | Optional user-assigned managed identity selection; captured then scrubbed |
| `IDENTITY_ENDPOINT`, `IDENTITY_HEADER` | Required together for managed identity; captured by the credential then scrubbed |
| `HARNESS_REQUIRED_ROLE` | Optional Entra application role required in addition to caller identity |
| `HARNESS_VERSION` | Image git SHA for the authenticated health response |

The request's `model` is `<provider>/<model>` (the Azure deployment name for
`azure`); a bare id belongs to `HARNESS_DEFAULT_PROVIDER`.

A gateway's own search tool is named in the providers file. The relay adds
`web_search_tool` to the request's `tools` and charges `web_search_price`
(USD per search) for a model that lists no price of its own; Daimon runs no
search itself, so a gateway without one offers none. Every model of the
built-in `openrouter` provider searches (`{type = "openrouter:web_search"}`, at
a ceiling of 0.015 USD).

```toml
[[provider]]
id = "acme"
api = "chat_completions"
base_url = "https://llm.example.com/v1"
key_env = "ACME_KEY"
web_search_tool = { type = "acme:web_search" }
web_search_price = "0.01"
```

A reply that names no effort runs without thinking when the gateway's model list says
thinking is optional. For a gateway whose list does not say, add
`quiet_efforts = { "<model>" = "none" }` to the provider.

MCP `headers_env` values
are operator credential references, captured in memory before connecting. All
tools default to automatic execution; `tool_policy: {"write": "ask"}` requests
approval for a named tool (MCP names use `server/tool`). `deny` hides and refuses
a tool. Exact keys override `server/*`, which overrides the default `auto`. Action decisions are explicit: `allow` executes the tool, `deny` refuses it,
and `result` substitutes host-executed JSON (including null). Only `result`
may carry a result field.
The reserved `daimon-mcp` server references `DAIMON_MCP_AUTHORIZATION` as a
virtual environment name. A fresh turn supplies its full bearer in
`X-Daimon-MCP-Authorization`; the service resolves it in per-turn memory, never
in `os.environ`. A connector Daimon relays, at that server's address plus
`/connectors/` and its own name, shares the reference; no other server can. The credential is
excluded from request bodies, replay claims, logs and history, and known token
values are redacted if an upstream tool echoes them. A replay needs no header.
The Foundry gateway's allowlist does not include this header, so MCP turns
need direct ACA ingress.

Each server has 30 seconds to connect and list its tools, all at once; a tool call has only the
turn's deadline. A server that fails to, or is lost later, takes only its own tools away: the
model is told, and a call to a lost one is an error result. `daimon-mcp` failing at the start
ends the turn with kind `daimon_unreachable`.

Startup credentials are captured in memory, removed from `os.environ`, and
Linux `prctl(PR_SET_DUMPABLE, 0)` blocks same-UID reads of harness environment
and memory through `/proc`. Startup refuses if this protection cannot be set.
The image starts as root, prepares private state, then runs the service as UID
10000 with only ownership, signal and UID/GID switching capabilities. Tool
subprocesses use a separate persistent UID per session (starting at 10001). Only that
session's `work` and `tmp` directories are writable under
the harness HOME; the journal is private and skills are read-only to tools.
Children receive only PATH, HOME (workspace), TMPDIR (private session scratch),
LANG and PYTHONUSERBASE under work.
Each command stops at the turn's `limits.command_s` (300 seconds unset), never
past its deadline; its CPU limit never stops it first. The model reads that a stopped
command timed out, with its output so far. Tools also have 4 GiB address
space, 1024 processes, 256 open files and 256 MiB output-file limits; core dumps
are disabled. A session's files (`work`, `tmp`, and the shared scratch folders in
single-session mode) stay under `HARNESS_DISK_MB` (10240): a helper with the
tool's file access counts them before a command, then each second of command
time. A file grows only to the limit; over it, commands run with no room to write
and file writes are refused until files are deleted, and a command still writing
is stopped. Free space, read each second, sees what the count cannot (deleted files a
command holds open): under 1 GiB free, a command stops when it writes, or when a
background process of its conversation does; a command that only reads runs on.
Workspace setup (uploads, clones) runs under the same watch and fails with a setup
error when stopped; at or over the limit, a message's files are refused, so uploads add at most one message's files past it. Output
is bounded to 256 KiB with a truncation marker. Every command exit kills its process
group, and turn cleanup kills any remaining processes of that session UID.

Production refuses startup without UID switching. There is no same-UID
production fallback. `HARNESS_TEST_MODE=1` permits unprivileged offline tests
only with an injected fake adapter and no configured model/service credentials.
The model's file tools use isolated Python helper processes under the session
UID. Descriptor-relative traversal refuses symlinks at every component; open
file descriptors are checked for regular files and used for ownership changes.
FIFOs/devices are refused without waiting. A refusal reaches the model as a fixed reason
(old text not unique, no such file, not UTF-8 text), never a path or file content. A
read stops at 100,000 characters with a marker saying so. Helpers have wall/CPU/memory limits,
and the SDK awaits these subprocesses without file-operation threads. Every turn
owns its tool workers, including invocations abandoned by the SDK. Cancellation
signals and joins them, then kills remaining session-UID processes before
`turn_ended` or successful cancellation acknowledgment. Cleanup waits are bounded;
if a worker cannot be joined, the session remains active and refuses another turn.
The journal refuses tool events for an ended turn. SDK/MCP logs,
including connection failures and tracebacks, are redacted against all active
turn credentials before handlers receive them.

## Wire and persistence

All `/v0/*` calls require bearer authentication. `POST /v0/turns` normally returns
SSE, or `202 {"accepted":true,"turn_id":"..."}` when the caller requests
`Accept: application/json`. Poll `/v0/sessions/{id}/events?after_seq=N` for all
subsequent records until `turn_ended`; polling also recovers a dropped stream.
With `&wait_s=N` (up to 5, capability `events_wait`), a read that finds nothing while a
turn runs answers at the next record or after N seconds.
Sequence numbers are per session and strictly increase. Repeating a key with
the same request replays records; conflicting key/turn payloads return 409.
Only one turn runs per session.

Every call a turn makes has an id of the harness's own, unique within the turn,
which its `tool_use` event carries. Each MCP `tools/call` names that call in
`_meta["daimon/call"]` (`CallRef`: `call_id`, and `thread_id` for a worker), so
Daimon runs an approval-gated tool only for the exact call a person approved.

Since 0.2.0, `GET /v0/sessions/{id}/outputs` lists the regular files under the
session's `work/outputs` (500 files), `GET .../outputs/{output_id}` returns one
as base64 (32 MiB), and `POST .../outputs/{output_id}/delete` marks it sent: it stays
in the workspace and is listed again only once its time or size changes. The record is
`work/.daimon/sent-outputs.json`, so it follows checkpoints and workspace moves. They
run as the tool user, never follow symlinks or hard links, and an id whose file
changed since listing returns 409.

`$HOME/.daimon/turns.sqlite3` owns unique turn/key claims; each session's
`$HOME/.daimon/sessions/<id>/journal.sqlite3` holds its event log and conversation
history. Writes use SQLite WAL with synchronous FULL. All runtime SQLite operations run
on a serialized worker thread; indexed terminal state makes polls independent
of prior turns. `$HOME/sessions/<sha256(session_id)[:32]>/work` holds tool files
and the sibling `skills/<name>` holds skills (`SKILL.md` plus files). URL skills
are refused in v1; provide an inline bundle. The model instructions list each skill's
name, `SKILL.md` path and description (its first prose line without one, at most 1,024
characters); the model reads the body from the file. Inline skill file paths cannot escape
their directory.

Disconnecting a stream does not cancel a turn. Cancellation and deadlines stop
local work, including shell process groups. On restart, a previously claimed
unfinished turn is marked interrupted and replayed; it is never re-executed,
because a tool may already have changed an external system. Pending approvals
are interrupted on restart. A client must submit a new turn to continue.

Before model I/O, `model_request_started` is committed with SQLite FULL durability.
Its generated request ID is reused by exactly one measured usage or
`usage_unavailable` error record, including cancellation and restart recovery,
which only a late usage (below) may follow.
The driver can hold unmatched starts as unknown usage if the process crashes.
One usage event is recorded immediately per response. On the pi loop, a whole answer whose
usage is missing or adds up wrong is recorded with its estimate; on the other loops missing
usage fails the turn with `usage_missing`. A request the provider
refused (an error status) or never received is a zero usage, on every loop. A
timed-out, cut or cancelled request with no measurement emits `usage_unavailable` with its request identifier, its generation
and an estimate from the bytes sent and received. When its provider has a usage
lookup (OpenRouter's `/generation`), the relay asks it for up to 45 seconds and
records the measured usage under the same request ID, after `turn_ended` if the
turn is over; else it records the estimate, marked `estimated`. A lookup a stop
cut short is taken up again at the next start, so it never holds the worker busy.
A request a restart found open closes with the estimate its start recorded.
An own-key request's cost adds the provider's charge to the gateway's fee.
`/v0/complete` streams its call and records the same way: a call cut or failed
after it was sent answers `completed` with no text and its usage, also after a
restart. A turn's cost limit holds each unmeasured request at the dearest
measured one; on a model with no price, a request billed with no cost, an
estimate included, stops it. Conversation
history includes encrypted reasoning items requested for stateless Azure Responses
continuity ([Azure reference](https://learn.microsoft.com/azure/cognitive-services/openai/quickstart#encrypted-reasoning-items))
and is committed at successful turn completion. User input and redacted tool
side-effect summaries are checkpointed during the turn, so interrupted turns
remain in future context. A context-window rejection retries once after removing
older history and compacting large tool outputs, with a `context_truncated`
notice; reasoning items and their paired calls/results from the current turn
are retained together. pi summarizes older history once it fills half the model's
window. If that fails, a turn that has done nothing yet runs once more without the older
history, with the same notice. A message too long by itself ends the turn with
`thread_too_long` and is left out of the history.

## Foundry hosted agents

Foundry hosted deployment is not supported. Daimon's host reaches a harness with
a bearer token over HTTP(S), and the Foundry gateway strips `Authorization`.
Its `x-agent-*` headers are unsigned, so a tool process could forge them over
loopback. `HARNESS_AUTH_MODE=foundry_gateway` therefore refuses startup. Run
the image (Linux amd64 and arm64, port 8088, `/readiness` for health probes)
on Azure Container Apps with private ingress and bearer authentication, or
with Compose.

Other clients can still send the Invocations 2.0.0 envelope, which wraps one C3
call:

```text
POST /invocations
Authorization: Bearer <HARNESS_TOKEN>

{"c3":{"method":"POST","path":"/v0/turns","query":{},"body":{...}}}
```

`POST /invocations` dispatches the envelope to the same C3 handlers, keeping
JSON status and SSE content. To replay, wrap a GET path with
`query:{"after_seq":N}`; to approve or cancel, wrap the matching POST path.

## Azure Container Apps session-pool routing

Daimon's host does not route through a session pool or sign in with Entra.
`DAIMON_SELFHOSTED__HARNESS_AUTH_BINDINGS` is ignored, and an environment
record that uses a session pool or another sign-in is refused as not
configured. A harness on a session pool therefore needs a token the host
holds; verify live that `Authorization` reaches the container. Each sandbox is
ephemeral: use a long timed cooldown, and checkpoint and restore durable
state before relying on workspace persistence after sandbox destruction.

## Pool manager

`python -m daimon_harness pool` runs the manager. It starts as root, makes its
directories, then drops to UID 10000 with the Docker socket's group as its only
group, and refuses to start when that group is 0. It serves the host's calls on
`HARNESS_LISTEN` (`<host>:<port>`, default `0.0.0.0:8088`, or `unix:<path>`),
starts one container per conversation from its own image through the Docker
socket (Engine API 1.45 or newer), and forwards each call over that container's
Unix socket. It serves `/v0/healthz`, `/v0/models` and `/v0/complete` itself.
`/readiness` needs no token and reports `busy` while a turn runs; a turn parked
on an approval is not busy.

Mount the manager's own volumes at `/run/daimon-pool` (the `shared/` and
`conv/<key>/` socket directories), `/var/lib/daimon/checkpoints` (checkpoints
by conversation) and `/home/harness` (the pool secret, the model-list cache,
the `/v0/complete` database). Conversation containers get the home volume
`<project>_conv_<key>`, no network, default confinement and six capabilities.
Provider keys are read from the environment at start and stay in the manager;
each container gets a derived token for the manager's pass-through,
`POST /p/<key>/<provider>/<route>`, which allows only the provider's one model
route and logs one `pool.model_request` line per request, with its usage or,
when the provider reported none, its estimate.

| Variable | Purpose |
| --- | --- |
| `HARNESS_POOL_MAX_RUNNING` | Containers at once (default 4); an idle one is evicted, else 503 `pool_full` |
| `HARNESS_POOL_SPARE` | Containers kept started for new conversations (1; 0 is off); see below |
| `HARNESS_POOL_IDLE_S` | Idle seconds before removal (900) |
| `HARNESS_POOL_MEMORY_MB`, `HARNESS_POOL_CPUS`, `HARNESS_POOL_PIDS` | Per-container limits (2048, 1, 512) |
| `HARNESS_POOL_KEEP_DAYS` | Days a conversation may sit unused before deletion (30) |
| `HARNESS_POOL_EGRESS_ALLOW` | Comma-separated `host:port` pairs the egress proxy allows beyond public addresses on ports 80 and 443 |
| `HARNESS_DISK_MB` | The most one conversation's files take on disk (10240), passed to every container |
| `HARNESS_DAIMON_MCP_URL` | Optional pin of Daimon's own MCP address, passed to every container |
| `HARNESS_MCP_CRED_*` | Operator MCP credentials, passed to every container |
| `DOCKER_HOST`, `DOCKER_CERT_PATH` | Docker endpoint (default the local socket); TLS files for tcp |

A spare starts under a random key, with its own volume, token and socket like any
container, and holds no conversation's data. A new conversation takes it for good:
the manager writes `homes/<conversation key>`, holding the spare's key, on both of
its volumes before the first call goes in. Spares fill free places only, up to
`HARNESS_POOL_MAX_RUNNING` less one, and give way to a conversation that needs one.

Each container sets `HARNESS_CHECKPOINT_DIR` (checkpoints as files; setting it
with the Blob variables is refused) and `HARNESS_EGRESS_SOCKET`, which starts a
forwarder on `127.0.0.1:3128` piping to the manager's egress proxy.

## Durable checkpoints for ephemeral sandboxes

Configure the harness with `HARNESS_CHECKPOINT_ACCOUNT_URL` (an HTTPS Azure
Storage account origin), `HARNESS_CHECKPOINT_CONTAINER` (an existing private
container), and optionally `HARNESS_CHECKPOINT_KEEP` (1–100, default 3).
Checkpointing requires `HARNESS_SESSION_MODE=single`. Grant the harness identity
Storage Blob Data Contributor on the checkpoint container. Provision the
container separately; the harness never creates cloud resources. Azure Blob
[encrypts stored data at rest](https://learn.microsoft.com/en-us/azure/storage/common/storage-service-encryption).

The service captures `ManagedIdentityCredential` before scrubbing the identity
environment. It requires the header-protected `IDENTITY_ENDPOINT` and
`IDENTITY_HEADER`; it never falls back to IMDS, workload identity files, account
keys or connection strings. The workspace exporter uses a dedicated signal identity with
a minimal environment; only the service can access the archive, journal and
storage client. If the live pool exposes only a tool-reachable session identity,
run no ephemeral sessions until a host-minted, per-session SAS carrier exists.
Live authentication and identity isolation still require deployment verification.

Before any model I/O, the service writes a compact turn claim to
`sessions/<sandbox_id>/wal/<turn_id>.json` and updates it with each durably
journaled `model_request_started` before that request reaches the model. The
record contains the original request digest, a credential-free recovery identity,
request inventory and event high-water; prompts and skill bundles are omitted.
Write-ahead or sequence-reservation failure returns retryable
`durability_unavailable` before crossing the failed paid-work barrier. If no
reserved sequence is available, the service returns HTTP 503 rather than
allocating an unreserved terminal event. These small writes use a separate
worker from asynchronous workspace uploads. Restore loads remote claims newer
than the checkpoint; a known idempotency key replays an interrupted outcome and
never repeats tools or model calls. Measured usage in the remote inventory is
replayed with its original request ID, model and token counts. Only started
requests with no usage record become `usage_unavailable` for reconciliation.

Each `model_request_started` commits its remote write-ahead before replay exposes
it. After tool workers stop, every terminal turn (including cancellation) checkpoints the SQLite journal, history, turn/idempotency inventory
and `work/` to `sessions/<sandbox_id>/<seq>.tar.zst`. SQLite's backup API includes
committed WAL data. Upload failures are logged by stage and exception class and
mark the session not durable until a later successful snapshot. They never seal
polls, cancellation or later turns. A `checkpoint_warning` notice is emitted as a
non-terminal native notice on the next new turn: once per session for failed or
partial snapshots, and once for each damaged one. A durable
pending marker retains late upload failures after the completed turn's reader
closes, including across a local process restart. SQLite snapshot capture runs on the
journal worker; workspace export, upload and retention run separately with one
in-flight attempt and one coalesced pending snapshot. Polls and new turns do not
wait for workspace uploads; sequence and inventory commits remain correctness
barriers. The manifest caps escaped UTF-8 bytes, records a skip count
and bounded sample, and shares workspace name validation with restore. Combined
archive limits degrade to journals only. Export staging stays service-owned on
the session filesystem. Old snapshots are pruned only after a successful upload.

In production the exporter has a dedicated real/effective/saved UID (60001,
outside the session tool range). Its filesystem UID and group are the session's
tool identity, so it can read exactly the same workspace files and cannot read
service secrets, journals or Blob credentials. A small trusted bootstrap starts
with UID 0 using the service's existing CAP_SETUID, sets these identities, then
clears every capability, disables dumpability and sets no-new-privileges before
opening workspace data. Its environment contains only PATH/LANG; only pre-opened
archive/staging descriptors cross the service-owned snapshot boundary. The tool
cannot signal or ptrace the exporter, and tool-UID cleanup cannot kill it. No
filesystem bypass capability or broader file permissions are granted.

An exporter killed or timed out is retried once immediately with its partial
output truncated. No checkpoint is published until export exits successfully.
Persistent failure keeps the durable pending marker; the next authenticated
request schedules another background attempt without delaying the request.

Cleanup broadcasts SIGKILL as the session tool UID, then enumerates only numeric
entries actually present in `/proc` and probes each PID's signal permission and
state. Work is proportional to present processes, independent of `ns_last_pid`
and PID allocation wrap; survivors above a wrapped counter are still checked.
Verified zombies cannot write and are left for their parent/tini to reap. A live
or unverifiable signalable process at the deadline fails cleanup and preserves
the I5 seal. Disappearance is confirmed with ESRCH, including ENOENT stat reads.

Enumeration requires verified proc mount visibility. With hidepid enabled, the
trusted cleanup helper and the disk helper (which lists tool processes by what they
write) alone receive supplementary group **60002** and the proc mount must have
`gid=60002`; ordinary tools and exporters never receive it.
A trusted `python -I` bootstrap starts at UID 0, then drops every root UID before
signalling: real UID is the session tool UID (Linux signal permission), effective
and saved UIDs are **100000 + session tool UID** (preventing tool ptrace and
cross-session verifier signals), with no capabilities,
non-dumpable state and no-new-privileges. The bootstrap opens no workspace data.
These reserved identities are outside the session UID/group range (10001–60000)
and own no workspace or credential files. It lets trusted cleanup see even non-dumpable
tool processes without giving tools cross-session visibility. Multi mode refuses
startup without `hidepid=2,gid=60002` (or `hidepid=invisible,gid=60002`); cleanup
fails closed if it cannot verify proc visibility. Single mode normally uses
`hidepid=0`; a hidden proc mount needs the same verifier exemption.

A dedicated cgroup v2 leaf with `cgroup.kill` would avoid proc visibility
requirements, but the cached production image's cgroup mount is read-only and
has no delegated subtree. ACA delegation has not been verified live, so this
implementation uses the proc fallback and does not depend on writable cgroups.
Operators must supply the proc mount options before service startup; the service
does not acquire mount capabilities. CI configures the multi-mode mount as root,
then drops privileges before running tools. The production-image probe also
burns 256008 real PIDs (`HARNESS_PROBE_PID_BURN=1`) and verifies subsequent tools,
cleanup, checkpoint publication and restore.

An authenticated first turn, poll, action or cancel restores the latest snapshot
when local state is empty. An interrupted restore retries before serving.
A snapshot that reads in full but is damaged is kept as `<name>.unreadable` (the
newest one of a session) and logged (`checkpoint_unreadable`); restore goes on from
the one before it, or from none, and the next turn carries a `checkpoint_warning`,
also when that start failed or its sandbox was lost. Write-ahead records still
name every turn and cost, so no turn runs or bills again. A snapshot or record that
a newer harness wrote (an unknown `layout` in the manifest, an unknown file or
request field) is never set aside: requests answer a retryable 503 with kind
`checkpoint_newer` until that version, or a later one, runs again. A failing store, a
damaged write-ahead record and conflicting local workspace state fail closed. Journal
sequence numbers, history and replay keys continue without re-executing a turn.
Every request includes `after_seq`, seeded from the host's persisted session
projection, including after a host process restart.
An ahead-of-local client cursor is accepted even when remote storage is entirely
empty (no checkpoint, WAL or reservation). It creates a durable restore fence
and a covering history gap above that cursor; subsequent stale-cursor submits
continue normally. Missing bytes cannot be recovered, but sequences are never reused.
Restore durably places its next event above the checkpoint, remote reserved
high-water and client cursor before publication. An abandoned reservation emits
`history_gap` with reason `sandbox_restored`, including when the checkpoint covers
the client's cursor. Sequence safety never depends on a fresh client cursor. Recovery then repairs
in-flight turns. The driver normalizes this to an authoritative mux history gap
and reconciles usage. Sequence numbers remain monotonic across lost sandboxes.
An unfinished restored turn ends as interrupted; every started request without
usage becomes `usage_unavailable`, preserving unknown usage for reconciliation.
A completed request whose usage missed both the latest checkpoint and remote
write-ahead stays unknown; no zero-token observation is fabricated.

Every transport call requires an explicit persisted `after_seq` high-water,
including cleanup cancellation; the transport never defaults it to zero.
Every C3 request carries the nonsecret `session_id` query parameter. For cold
actions/cancel it is required when checkpointing is enabled, and must match the
sandbox's binding and the turn's session. For turns and polls it must match the
body/path. The driver preserves existing query parameters and sends this context
through both direct and invocation transports. Older harnesses ignore it.

Workspace snapshots support regular files and directories, up to 512 MiB and
50,000 entries and depth 32. Unsupported entries (links, FIFOs, sockets,
devices and unreadable files) are skipped. Limits produce a degraded workspace
snapshot with journals preserved; the manifest records skipped paths/reasons
(up to 100 samples, plus the full skip count). Files keep owner execution only
(0700 for executables, 0600 otherwise); special permission bits are stripped. Extraction
rejects traversal and links, verifies file digests and SQLite integrity, and
publishes the workspace while still service-owned before handing it to the tool UID. Skills and tmp
files are regenerated and are not durable workspace state. Use a long timed pool
cooldown (for example, four hours) to reduce churn; checkpoints provide recovery
when Azure destroys a sandbox.

Blob access follows the Azure SDK's
[upload](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blob-upload-python)
and [download](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blob-download-python)
APIs. The harness also runs without checkpoint configuration for local persistent
volumes; ephemeral production pools must configure and verify recovery before
you run turns on it.

## Tests

```sh
uv run pytest apps/harness
```

The data extra pins `pymc-extras` 0.7 because 0.8 imports symbols absent from
the locked PyTensor version. A CI import test exercises the combined stack.

Production Azure templates default `AZURE_OPENAI_DEPLOYMENT` to `gpt-6.1-sol`;
the harness executes the deployment named by each turn request.

The default suite uses a fake adapter and a mocked Azure HTTP transport under
the real Agents SDK. The live Azure test is skipped unless `AZURE_OPENAI_ENDPOINT`
and either `AZURE_OPENAI_API_KEY` or `AZURE_CLIENT_ID` are set; it uses
`AZURE_OPENAI_DEPLOYMENT` (test default `gpt-6-luna`) and incurs model usage.
The live test refuses any deployment other than `gpt-6-luna` (C12). It also
checks the Responses model echo before the SDK continues, accepting Luna or
a dated Luna version and aborting on another model with the distinct,
non-retryable `c12_model_mismatch` probe error. SDK retries are disabled.
The echo check happens
after the first request: never alias another model as `gpt-6-luna`.
For cheap smoke tests, deploy `gpt-6-luna` version `2026-09-22` and set
`AZURE_OPENAI_DEPLOYMENT=gpt-6-luna`. The harness uses each request's model
as its deployment name. See [Azure model selection](../../deploy/azure/README.md#model-selection)
for SKU, region and billing configuration.


MCP environment references must start with `HARNESS_MCP_CRED_`; the sole
exception is the in-memory `DAIMON_MCP_AUTHORIZATION` reference reserved for
`daimon-mcp` and the connectors it relays. Unscoped process variables are rejected before resolution.
Credential-bearing servers require HTTPS, except literal loopback addresses or
`localhost`. With `HARNESS_DAIMON_MCP_URL` set, Daimon MCP URLs are compared
after normalizing host/default port and trailing slashes, and a different server
name cannot alias the reserved URL.

Inline skills support UTF-8 text and base64 binary files with a verified SHA-256
digest (canonical encoding documented in the mux README). The harness rechecks
28 MiB per-skill and 56 MiB per-turn decoded limits, stages complete bundles under
the session's `skills` directory, and records digests under its private
`$HOME/.daimon/sessions/<id>/skills` directory. An unchanged
digest skips rewriting files; changed bundles replace all previous files. Seed
names containing underscores remain valid. Symlink roots and traversal paths
are refused. Message deltas and their final snapshot share a session-unique
`message_id`.


Every operator MCP credential must have an entry in `HARNESS_MCP_CRED_BINDINGS`:
`[{"name":"HARNESS_MCP_CRED_SAMPLE","origin":"https://tools.example","tenants":["11111111-1111-1111-1111-111111111111"]}]`.
The harness captures this list at startup and refuses unbound names or a server URL
whose normalized scheme, host or port differs. Paths may vary within the bound
origin. Operator bindings require an exact HTTPS origin.
Tenant UUIDs are checked by the host builder; `["*"]` is for single-tenant installs
only. Provision host and harness lists from the same operator source. The virtual
Daimon credential continues to use its separate reserved-URL binding.

Multi-session startup scans writable storage mounts for shared directories
writable by tool identities (including `/tmp`, `/var/tmp`, `/dev/shm`, and
`/run/lock`/`/var/lock`). Writable mode bits or ACLs refuse startup; provision
these locations without shared write access. Tools use their private `TMPDIR`.
At command and turn completion, cancellation, and timeout, a helper under the
session UID kills all that UID's processes, including detached descendants,
without relying on procfs visibility. It retries until `ESRCH` or a bounded
retry deadline (Linux may return success when only inaccessible UIDs remain). Pipe draining and process waits are bounded.
The container runs tini as PID 1 to reap orphaned descendants.

A refused turn is logged as `harness.turn_refused` with its reason, never its text.

Log redaction runs at handlers after SDK logger filters, preserving their header
masking and interpolation arguments. It covers startup secrets (including Azure
API keys and harness bearer tokens), operator MCP credentials, per-turn MCP
credentials and acquired Azure bearer tokens. SDK debug logging uses the same
redaction path. Cancellation waits for protected journal finalization and cleanup
before acknowledgment, including when it arrives during finalization itself.

Async Azure credentials use the image's explicit `aiohttp` dependency. CI starts
the production service without an API key and obtains a token from a loopback
managed-identity endpoint stub through the real Azure async credential transport.
Command cleanup also covers cancellation while subprocess creation is pending:
creation is shielded, and cancellation waits for the child to be registered,
terminated and reaped before returning.

Model authentication accepts an API key or `ManagedIdentityCredential` only.
Managed identity requires ACA's header-protected endpoint; IMDS-only and developer
credential chains are refused. File-backed identity sources, certificate paths,
and mounted Kubernetes/workload token paths refuse startup even with an API key.
Startup parses `/proc/self/mountinfo` and checks every external mount for
tool-readable regular files, regardless of its name or read-only flag (including
traversal permissions and ambiguous ACLs). Only the image root, container network
configuration, system filesystems at their system paths, and isolated session
directories are exempt. Persistent HOME mounts are checked outside `sessions/`.
Credential caches are checked separately. Do not mount credentials
into the tool filesystem. The image probe verifies refusal with a projected 0644
token before the service drops its startup UID.

Incomplete Azure responses preserve their measured usage and partial text but end
with outcome `errored`, kind `model_incomplete`, and the provider's reason (or
`unknown` when absent). All other non-completed statuses, including failed,
cancelled, queued, in-progress and missing statuses, also end errored with kind
`model_failed` and the provider error code/message when available. These responses
never execute tool calls. CI also binds a synthetic 0644 `/mnt/model.env` to
verify that generically named credential mounts refuse startup.

The offline `tests/test_interop_driver.py` suite connects the real mux driver to
uvicorn on an ephemeral loopback port. It covers measured usage, tool writes,
approval execution, cancellation, cursor recovery after a dropped reader,
reconstructed-driver idempotent resend, a fresh driver opening a stream before
the first send, and narrowed built-in/MCP permissions.
The MCP case uses a local HTTPS server and the real Agents SDK with a synthetic
Azure response client; it checks the model's tool definitions and deliberately
requests a denied tool to prove refusal. These tests run in the harness CI job.
At each synthetic model I/O boundary it checks the durable HTTP log already
contains exactly one new request start, with one matching usage record per
completed request. Recovery gates approval emission until the reader closes and
compares the entire recovered event suffix against the durable journal.

## Codex loop spike

`HARNESS_LOOP=agents_sdk` is the default. `HARNESS_LOOP=codex` selects the
open-source Codex app-server loop; invalid values refuse startup. The image
includes the Codex 0.162.1 binary for linux/amd64 and linux/arm64 from the
upstream release, each verified by the SHA-256 in the Dockerfile. Local runs need the same version on PATH, or
an absolute `HARNESS_CODEX_BINARY` path. Initialization checks the version.
The upstream Apache-2.0 LICENSE and NOTICE are in `licenses/` and the image's
`/usr/local/share/licenses/codex/` directory.

The image also carries the pinned pi 1.10.0 release for linux/amd64 and
linux/arm64 under `/opt/pi` (`pi` on PATH), each archive verified by the
SHA-256 in the Dockerfile. Its MIT licence is in `licenses/pi/` and the image's
`/usr/local/share/licenses/pi/`. Local runs need the same version on PATH, or
an absolute `HARNESS_PI_BINARY` path; `pi_adapter.check_pi_version` refuses any
other version.

`HARNESS_LOOP=pi` runs each turn in one pi process with no key and no tools of
its own: its model requests go through the metering relay, and its tool calls
come back to the harness gate. It serves every configured provider, with
effort, web search and the command limit; the other loops reach the Azure
provider only. `service.capabilities` decides what each loop lists.
pi carries no video, so a clip a person shares is saved like any file and
leaves a marker with a fresh nonce in the prompt; for a chat-completions model
that lists video, the relay attaches the clip to the user message holding that
marker, at most four clips and 14,000,000 bytes a turn. The bytes never reach
the journal: a turn parked on an approval keeps its clips in the service's own
session directory until it ends, so it shows them again after a restart.
Only a model of a chat-completions provider lists video, named or discovered,
so any other model gets the "can't read videos" line and the saved file.

The Codex provider uses the Responses wire API through an authenticated
loopback relay. The relay sends requests to
`$AZURE_OPENAI_ENDPOINT/openai/responses?api-version=$AZURE_OPENAI_API_VERSION`,
sets the request's Azure deployment, disables storage and redirects, and
acquires authentication from the harness's captured API key or managed identity.
Azure, harness and MCP credentials never enter Codex config or environment.
Only a fresh relay capability appears in a service-owned 0600 file under a
private 0700 temporary directory. The listener binds 127.0.0.1 and compares the
capability in constant time; unauthenticated requests cannot start model I/O.
The directory is removed after controller cleanup.

A private minimal model catalog selects direct function tools and full Responses,
independent of Codex's bundled deployment metadata. Plugins, marketplace/tool
suggestions, host skill discovery and code mode are disabled.

Codex receives `harness_*` dynamic tools. Their implementations are the same
harness bash/read/write/edit and streamable HTTP MCP handlers used by the
Agents SDK loop. They enforce `auto`/`ask`/`deny`, exact MCP `server/tool` keys,
`server/*`, tool limits, host-supplied results, credential origin bindings,
redaction and tool UID isolation. Denied tools are omitted from model requests;
local rejection handlers refuse hallucinated denied calls. Native Codex
shell/exec/patch/environment execution is disabled and filtered at the relay;
any native call or native approval request fails closed. Codex's read-only
sandbox is additional protection; the harness UID boundary remains authoritative.
No MCP credential or upstream MCP server is configured in Codex itself.

For each upstream HTTP request, the relay awaits the wrapper's durable
`model_request_started` callback before acquiring a token or contacting Azure.
It records measured provider usage before releasing tool calls to Codex.
Function-call stream events are held until successful completion, so incomplete
responses never execute tools. Missing usage produces `usage_unavailable` and
an errored turn; no token totals are inferred from Codex notifications. Text
deltas stream through app-server with a turn-qualified message ID shared by
the final snapshot. Cancellation sends `turn/interrupt`, bounds controller
shutdown, reaps it, cancels relay handlers, and uses the existing wrapper's
protected tool cleanup and journal finalization.

The harness journal/history remains canonical. Each turn starts an ephemeral
controller and prepends saved Responses items at the relay, preserving tool
calls/results and reasoning without trusting Codex's local rollouts. There is
no native thread resume/export or cross-backend history migration guarantee.
The Agents SDK context-overflow retry is not yet implemented for this backend.
Remote WAL/checkpoint guarantees depend on the wrapper implementation; this
adapter does not add a separate durability mechanism.

Offline validation (all model fixtures use `gpt-6-luna`):

```sh
HARNESS_LOOP=codex uv run pytest apps/harness
HARNESS_LOOP=agents_sdk uv run pytest apps/harness
# Root subprocess only; drops the service to UID 10000 and tools to UID 10001.
sudo python apps/harness/tests/codex_relay_probe.py
```

Tests that exercise codex-rs itself skip when the binary is absent locally.
CI installs the checksum-verified 0.162.1 binary in the harness test job and
runs `codex --version` plus the running-controller tool-UID relay probe in the
image job. The general harness/driver tests
continue to inject their existing fake adapter. Codex-specific tests additionally
run the real binary against synthetic Responses SSE and a local HTTPS MCP
server: tool loops, approvals, denial, supplied results, durable request starts,
streaming message identity, cancellation, recovery, idempotent resend, history,
API-key/managed-identity capture and MCP credential redaction. The standalone
UID probe verifies that a real tool process cannot read the relay capability or
controller memory/environment and gets HTTP 401 when calling the relay.
No test needs an Azure resource or real model key. The optional live SDK test
uses `AZURE_OPENAI_DEPLOYMENT=gpt-6-luna` only and refuses every other value.

Production enablement remains subject to normal review and live Azure protocol
validation; leave the default on `agents_sdk` meanwhile. The image CI job builds the checksum-verified release stage.

Codex bundled skills and skill instruction injection are disabled explicitly.
The relay reconstructs user messages from authoritative C3 input and preserves
durable history verbatim. It records the stable ID of the controller's initial
user item and discards the injected user/developer preamble before it. It retains
compaction prompts and replacement summaries after that item, with private-path
scrubbing before provider I/O and history. Native in-turn compaction stays enabled;
older harness history still needs separate compaction (F55).
Marker-prefixed user text remains intact. Harness-provided skills remain
available through C3. Denied calls count toward `max_tool_calls`;
ordinary model requests and internal compaction requests each have a separate
`min(max_tool_calls + 2, 128)` cap. Both are metered; compaction requests do not
consume ordinary continuation slots.
Only the harness-owned Responses request fields and reasoning effort/summary
cross the provider boundary. Shutdown joins usage commits before turn end,
including when cancellation and the deadline overlap. Cancellation or deadline
expiry during controller shutdown forces a prompt reap and ends interrupted.

### Paid Luna probes

`HARNESS_LIVE_PROBE=openai` with `HARNESS_RUNTIME_MODE=probe` is an explicit
test-only override for either loop.
It captures `OPENAI_API_KEY` at startup and uses only
`https://api.openai.com/v1/responses`. Every probe turn must select `gpt-6-luna`;
other models are refused before I/O. An OpenAI key alone never selects this
provider. It also requires `HARNESS_RUNTIME_MODE=probe`; startup refuses the
override in production mode (the default) or if any `AZURE_*` or `IDENTITY_*`
configuration is present. Startup logs the selected provider. Leave both probe
variables unset for Azure deployments.

`tests/live_luna_probe.py` runs the real authenticated harness HTTP service,
local MCP, service UID 10000 and tool UID 10001. It audits the actual provider
usage alongside C3 inventory and saves sanitized events without headers or
keys. Run it only in an isolated root subprocess with a Python installation
and the pinned Codex binary accessible after the UID drop:

```sh
set -a
source ~/.config/daimon-nc/openai.env
set +a
HARNESS_LIVE_PROBE=openai sudo --preserve-env=OPENAI_API_KEY,HARNESS_LIVE_PROBE \
  /opt/venv/bin/python apps/harness/tests/live_luna_probe.py \
  --binary /usr/local/bin/codex --output apps/harness/tests/live
```

The build-host probe scopes credential-file scanning to its private scratch
root to avoid traversing unrelated Docker overlays. It retains real UID
separation, environment scrubbing and non-dumpability. This does not validate
the production image's mount layout; run the existing image probes in CI.
Keep the probe output with the image version, model and test conditions to compare runs.


The long-turn compaction probe adds `--backend codex --scenario compaction` to
the command above. It runs 14 distinct large `seq` commands sequentially, verifies
exactly-once execution and observed checkpoint compaction, and saves measured
provider usage plus output digests in `codex-compaction.json`.

Event replay may include `replay_after_seq` to read an older range while
`after_seq` still carries the highest durable client cursor for restore fencing.
This lets a resumed invocation replay its saved baseline without reusing event
sequences after sandbox loss.

Graceful shutdown allows five seconds for pending checkpoint uploads and closes
the shared model/storage identity only after storage calls finish. A stalled
upload cannot hold process exit; its cleanup retains the credential and log
redaction until the call unwinds. Restore retains acknowledged remote usage at
its original sequence rather than publishing it again above the client cursor.

The journal persists `max_client_cursor` before acting on every authenticated
session request. Polls, turns, approvals and cancels all raise the same ratchet;
a stale request never lowers it. Every new event uses the greater of the next
local sequence and `max_client_cursor + 1`. A jump first commits a `history_gap`
for the skipped range, in the same transaction as the append. Polls announce a
pending gap even when no turn is active. The ratchet survives process crashes
and checkpoints; restore carries it into the replacement journal before repair.
`replay_after_seq` selects only the read range and never changes the ratchet.
Remote WAL inventory is imported with its original event sequence and identity.

`tests/test_sequence_ratchet.py` runs 100 Hypothesis traces in four parallel parts
and nine known traces, each with 8–24 operations plus first-turn and final
recovery checks. Its oracle records only HTTP events the host actually saw;
request cursors remain independent.
Stale-first restore, cold cleanup cancel, first-turn loss without a checkpoint,
failed reservation writes, approvals, turns, cancels and concurrent requests
check immutable sequence/body identity, terminal-or-gap coverage and one usage
outcome per observed request. No cloud or live model is used.

### Remote sequence reservations

With Blob durability enabled, the journal reserves sequence blocks of 1024 in
`sessions/<sandbox_id>/reservations/<reserved_high_water>.json` before allocating
outside its current block. On sandbox restore, the next event is above the
checkpoint, every abandoned remote reservation, and the persisted client cursor.
A covering `history_gap` announces the abandoned range, even for a stale first
poll or cold cleanup cancel. WAL inventory retains its original event bodies and
sequences; recovery outcomes use the new block. Client cursors remain an extra
fence and `replay_after_seq` still only selects the replay range.

Model starts and usage outcomes commit to the remote WAL before replay exposes
them. A lost upload acknowledgement leaves the same event in a local pending
inventory record; replay withholds it until retry confirms the remote commit.
Measured usage is retained through that failure and never replaced by unknown
usage. Reservation/inventory failure returns retryable `durability_unavailable`
and prevents paid work from crossing the failed barrier.

The CI guard in `tests/test_sequence_ratchet.py` uses only host-visible HTTP event
responses as its oracle, independently of request cursors. Its 100 generated
traces exercise stale-first recovery, cold cancel, first-turn crashes with no
checkpoint, failed reservation writes, and turn/action/cancel interleavings.
Mutation check: copy the harness package to a private temporary directory, change
`Journal._next_seq()` from `max(local_next, floor, cursor + 1)` to
`max(local_next, cursor + 1)`, and run the known-interleavings test with that copy
first on `PYTHONPATH`. The stale-first trace must fail with
`host-seen sequence reused`; the production implementation must pass. Do not run
this mutation against the working source or commit it.


### Recovery order and invariants

Before paid I/O, commit the turn claim, sequence reservation, and request start
locally and remotely. Retain every measured response locally even if its next
sequence reservation fails. Usage and terminal events reach the remote WAL
before replay exposes them. Full workspace checkpoints remain best effort.

On startup, authenticate and persist the caller cursor, then load remote
reservations and WAL inventory **even when the local journal is populated**.
Restore an empty sandbox from its checkpoint; merge immutable WAL events at
their original sequences. Flush local pending inventory and measured responses
only after that merge. Then repair unfinished claims: close unmatched requests
as unknown, and append one interrupted terminal. A durable terminal skips repair.
The same ordering applies mid-process if the remote upload succeeds but the
local SQLite commit rolls back (for example, a full disk). The journal enters
**DIVERGED** state, including when committing pending inventory after a lost
acknowledgement fails. Appends, recovery and new write-ahead serialization refuse
with retryable `durability_unavailable` until the next authenticated request
re-runs the startup WAL/reservation merge. The seal clears only after the original
remote event identities and reservation fence commit locally. A failed merge
keeps the seal, including across reopening the local journal. A process restart
also always reconciles before repair, so the in-memory seal need not write to a
full disk.

WAL uploads run on the serial WAL worker and merge the stored record before
replacement. Inventory and high-water never shrink: measured usage dominates
`usage_unavailable`, original measured event bodies/sequences remain immutable,
and conflicting measured counts or claims refuse the update. This remote union
is an additional safeguard; it does not authorize exposing a divergent local
outcome before reconciliation.

Only after repair succeeds may a new turn be claimed. The claim's task owns
warning delivery and finalization; submit performs no fallible work between
committing a claim and registering its executor. Failed recovery is retryable.

- **I1:** A sequence the host has seen never receives a different event.
- **I2:** Each started request has exactly one usage outcome. Measured usage
  durable in the local journal, pending response, or remote WAL is never
  replaced with `usage_unavailable`.
- **I3:** Each claim reaches exactly one terminal; no turn event follows it.
  Session-level history gaps may follow a completed turn.
- **I4:** Every claim has an executor or is repaired on the next authenticated
  request. Failed warning delivery cannot leave an unowned claim.
- **I5:** No tool side effects after a turn's terminal; no new turn while prior
  workers live. A finished executor is not proof of cleanup. Retain its context
  and retry cleanup on authenticated requests; return retryable 503 while cleanup
  fails. Recovery never ends a turn with a retained context or a live executor.

Failed journal reopen and cursor re-recording return retryable 503. A failed
reopen is retried lazily on the next authenticated request.


The recovery property generator includes remote usage upload before local commit,
paid-response reservation failure, warning delivery at an exhausted block, and
partial recovery failure followed by retry, and a mid-process local commit
failure after remote usage upload (both normal and lost-ack commits). Its host oracle checks immutable
sequences, durable measured outcomes, one terminal with no later turn events,
and host-visible completion/admission after warning failures. A separate regression uses the real 1024
boundary for warning delivery. Remote uploads extend a measurement-only oracle;
they never advance the simulated host's event cursor.

Reproduce the fifteen isolated mutation checks from the repository root:

```sh
scratch=$(mktemp -d)
HARNESS_MUTATION_IMAGE=daimon-harness:l4-hardening \
  uv run python apps/harness/tests/recovery_mutations.py "$scratch"
```

The script reverts each fix separately in copied source, using the same Hypothesis
property (seed 7, including explicit regression traces). Expected pytest exit: 1
for mutations 1–6, 8–13 and 15. Restoring startup repair before WAL reconciliation loses measured
usage; restoring submit-owned warning delivery strands a claim; removing pending
measured-response persistence loses measured usage; removing terminal WAL records
emits events after a terminal; disabling the divergence seal makes a mid-process
commit rollback replace the host's measured outcome with unknown. Mutation 2
asserts HTTP acceptance, a terminal in the host's poll, and successful admission
of the following turn, rather than inspecting executor ownership. The original
source remains untouched. Mutation 6 discards the failed executor’s context and its independent cleanup
lease, treating task completion as recovery permission; it fails with a clear I5
assertion on the host poll. The generator includes cleanup failure with live
workers, plus an explicit trace; a separate regression uses real cleanup timeouts.
Mutation 7 runs the production image overlap probe (Docker and a cached harness
image are required). It restores the exporter to the tool UID and must exit 1
with `exporter killed by tool cleanup (checkpoint data loss)`. The normal probe
suspends export after workspace bytes reach its pipe, overlaps a tool command and
UID cleanup, resumes export, and verifies the restored files and modes.

Cursors and generated events share the driver's `0..2**53` wire range. An
unseen cursor must leave space for a gap and a 1024-event reservation, or the
harness rejects it with 422 before persisting the ratchet. In particular,
`after_seq=2**53` and `2**53-1` cannot fence a session beyond the wire range.
Cursors from events actually emitted by this journal remain valid for replay;
reservation writes and event/gap allocation never exceed the wire maximum.

Mutation 8 restores the PID allocation-range scan; the
4-million-PID/wrap regression must reject it. Mutation 9 restores the empty-remote
cursor rejection; an explicit and randomly generated property operation must
fail with `empty remote cursor fence rejected`. The production PID-burn image
probe is enabled in CI's single-session run. Neither image probe calls a model.

Cleanup runs outside the request lock under one coordinator per turn. Session
admission remains sealed until the owner and every verifier operation finish,
including threads whose async callers timed out. Three failed bounded rounds
request replacement only in single mode. Multi mode seals the affected
conversation, keeps reclaiming with backoff, and commits a visible terminal error
once workers stop. Other sessions stay available. The state machine below defines
the transitions and timers. Startup orphan verification uses a four-second helper
budget; the final procfs mount must exempt reserved verifier group 60002.

I5 covers local workers. Cancellation cannot recall a request already accepted
by a remote MCP server; its remote side effects can finish after the terminal.
Such servers need their own cancellation/idempotency controls. The harness joins
its local MCP worker before publishing a terminal and never retries a claimed
turn after sandbox loss.

Degraded checkpoint restores reconstruct pending user warnings from the durable
workspace omission report. Mutation 10 removes that reconstruction and must fail
the FIFO / HOME destruction regression. Mutation 11 disables cleanup escalation
and must fail the never-dying-worker regression. Mutation 12 restores unconditional
cancel success and must fail the terminal race stress test under both loops.
`/cancel` waits at most eleven seconds for an active executor to finalize,
returning retryable 503 if cleanup is still pending. Already sealed sessions
return 503 immediately. Success derives from the committed terminal;
a cancel racing with a committed completion returns `cancelled:false`.

Mutations 13–15 remove the active-owner watchdog/cancel escalation, remove the
per-UID verifier lock (production image paired cleanups), and restore multi-mode
process-wide failure. Each must fail its regression. Cached-image probes run
20 paired bash cleanups with zero failures and a multi-mode isolation regression
under production service/tool identities. No model is called.

### Cleanup and seal state machine

Each claimed turn owns one cleanup coordinator. The session's tool UID remains
leased to that turn until the owner and every cleanup operation have finished,
including verifier threads whose async caller timed out. Admission checks this
lease independently of whether the owner has committed a terminal or dropped its
context. No old cleanup may signal a UID after it is reused by a later turn.
Reads remain available while a healthy active owner drains; the lease blocks
admission, not event replay. Failed cleanup retains the retryable 503 boundary.

States and transitions:

- **ACTIVE:** the adapter runs under its deadline. Start its watchdog only after
  write-ahead and immediately before entering the adapter deadline. A cancel,
  adapter return, deadline, or watchdog transitions to **DRAINING**.
- **DRAINING:** stop accepting tools and run one coordinator that cancels workers,
  kills/verifies the UID, and joins every outstanding verifier operation. The
  owner and watchdog share this operation; they never launch competing cleanup
  rounds. Successful worker verification is not a cleanup failure merely because
  the owner is still committing history, usage, or its terminal. After worker
  verification, release owner finalization and supervise the owner itself for
  the derived durable-tail grace, even if the first cleanup round succeeded.
  Exceeding this grace transitions directly to **REPLACING** or **SEALED**;
  never join a cancellation-resistant owner without a timeout. A failed bounded
  cleanup round counts once, followed by backoff. Three failed rounds transition
  to **REPLACING** (single mode) or **SEALED** (multi mode).
- **REPLACING:** refuse new work with a retryable replacement error, fail readiness,
  and request platform replacement. Before exiting, recheck that cleanup is still
  exhausted. Do not tell single-mode callers to abandon a restorable session.
- **SEALED:** keep other sessions and readiness available; refuse new work in this
  session with a non-retryable `cleanup_exhausted` error. Continue reclamation with
  capped exponential backoff, without further escalation or process exit. A
  transient verifier failure can therefore heal. A never-dying process retains
  its UID and context until pod restart; multi mode cannot reclaim that UID safely.
- **RECLAIMED:** workers are stopped and all cleanup operations have joined. For
  a sealed multi-mode turn, resolve unmatched usage inventory and commit exactly
  one `turn_ended` (`errored`, `cleanup_exhausted`, `retryable:false`). The real
  driver stops polling on this terminal, and core shows the platform error card
  asking the person to start a new conversation. The failed conversation remains sealed.
  A stuck adapter outside a tool worker can therefore receive this terminal
  while its owner still runs: tools are disabled and the conversation stays sealed.
  Single mode requests process replacement even if worker verification succeeded
  when the owner exceeded its grace. For ordinary completion, the owner commits
  its original outcome. Release the lease only after the owner and coordinator
  finish; only an unsealed session can admit another turn. Retire per-turn cleanup results (including exception
  tracebacks), coordinator/session/verification records, and failed owner tasks
  only after both owner and coordinator finish and the context is released. A
  stalled owner retains its records until it exits or its process is replaced.
  For an unsealed turn, release the cleanup lease after the owner and verifiers
  finish even if an earlier cleanup timed out. Session preparation can then
  reconcile a diverged local journal from remote WAL before repairing the turn;
  it preserves measured usage and returns the existing storage error if storage
  remains unavailable, rather than an obsolete `workers_active` lease error.

Timers derive from the legal tail: a remote WAL operation is bounded at 15 s,
maximum bash cleanup is 17 s, supervisor worker cleanup is 10 s, and each
unmatched request plus the terminal can require a separate 15 s commit. Allow
that sum plus a scheduling margin for the owner's durable tail. Count a cleanup
failure per bounded cleanup round, never once per second while an otherwise
healthy owner commits. Watchdog cancellation cannot change an outcome already
chosen for finalization. Startup orphan verification uses the same four-second
helper budget as runtime cleanup. Per-session CPU limits remain necessary;
nice priority cannot help on Kubernetes without CAP_SYS_NICE. Parallel bash
commands sharing a UID still need per-call process isolation.
