# mux

`daimon-mux` is the provider-neutral interface between a managed-agent host and provider drivers. It defines shared types, ports, capability profiles, admission checks, durable state rules and errors. Provider SDK types and credentials stay inside each driver.

Daimon calls the contract from its core while retaining host responsibility for authorization, policy, resource ownership and billing. For the product's backend choices, see [Providers](../../docs/providers.md). For how a turn moves through the system, see [Architecture](../../docs/architecture.md).

## Package boundaries

The import name is `mux`, not `daimon.mux`. The package does not import Daimon. Contracts, profiles, errors and state rules do not import provider SDKs. Only a provider's driver imports its SDK. Import-linter rules in the root project enforce these boundaries.

Python product code requires Python 3.12 or later. The base dependencies are Pydantic and HTTPX. Install the SDK needed by a driver with an extra:

```bash
pip install '.[anthropic]'
pip install '.[openai]'
pip install '.[gemini]'
```

Run the command from this package directory.

## Package layout

| Module | Purpose |
| --- | --- |
| `mux.contracts.ids` | Scope, resource, model and page identifiers |
| `mux.contracts.config` | Backend configuration, resolved configuration and revisions |
| `mux.contracts.profile` | Capabilities, support levels and backend profiles |
| `mux.contracts.admission` | Capability checks and recorded fallbacks |
| `mux.contracts.events` | Typed event and content models |
| `mux.contracts.actions` | User input and required actions |
| `mux.contracts.receipts` | Receipts for provider operations |
| `mux.contracts.usage` | Metered usage observations |
| `mux.contracts.resources` | Agent, environment, session and skill resources |
| `mux.contracts.extensions` | Versioned provider extensions |
| `mux.contracts.ports` | Driver and host port protocols |
| `mux.errors` | Shared error taxonomy |
| `mux.state` | Pure state transitions and the reference store |
| `mux.profiles` | Declared provider profiles |
| `mux.drivers` | Provider driver packages |
| `mux.testing` | Fakes and conformance checks |

Public contract models are immutable Pydantic models. They reject unknown fields and preserve JSON round trips. Mapping values are read-only views.

## Profiles and admission

A channel stores a `BackendConfig` with its backend, profile, model, required capabilities and thread mode. The host resolves defaults into an immutable `ConfigRevision` and checks its digest before admission. An unknown profile or changed revision is refused.

A profile declares each capability as `native`, `emulated`, `unsupported` or `unknown`. A capability that is not declared is treated as unsupported. Admission runs before provider calls:

- Every core capability is required for a core profile.
- A required capability the profile lacks raises `UnsupportedCapability` and lists the gaps.
- An optional capability needs a configured fallback. Admission records the fallback it applies.
- A non-core profile can omit core capabilities unless the configuration requires one explicitly.
- Usage observations are required for every profile, so an unmetered turn is not admitted.

Profiles describe the driver contract, not every operational option in a product deployment. In Daimon, channel backend selection is feature controlled. A channel with no saved backend revision keeps its current default. A configured channel must pass admission and be supported by that Daimon release; it is refused when it is not. Daimon does not silently fall back to another provider.

Profiles and core capability checks are defined in `mux.contracts.profile` and `mux.contracts.admission`. `mux.profiles` exposes the declared profiles. The current profiles include Anthropic Managed Agents, OpenAI persistent workspace, OpenAI conversation-only, Gemini inline reuse and the self-hosted loop.

## Driver and host ports

`ManagedAgents` groups ports for agents, environments, sessions, events, artifacts, skills, models and usage. It also exposes capability reporting, admission and typed extension access.

Every port call receives a `Scope` from the host's authorization decision. Mutating calls carry an idempotency key and, where concurrent edits could conflict, an expected revision or binding generation. Drivers do not make host authorization decisions. `Sessions.migrate` is unsupported; changing backend configuration affects new threads.

A `ResourceRef` names a provider account or workspace. A `ProviderBinding` records which provider session backs a thread and at what generation. Its ID remains stable across generations.

`None` in a resource specification means “leave this unset”; the driver sends no value and the provider default may apply. An explicitly empty mapping or tuple is sent as empty. In a patch, `None` in `metadata` removes that key. Pages carry `has_more`, with a next cursor exactly when more results exist.

Extensions are typed and addressed by port type, namespace and version. Provider-specific configuration is validated by its driver. A profile that does not offer a namespace raises `UnsupportedCapability`; an unsupported namespace version raises `ExtensionVersionError`. There is no raw provider client port.

## State and recovery

`mux.state.store.StateStore` defines the host's durable state boundary. Each method is an atomic transaction. Pure transition functions in `mux.state` let stores apply the same rules. `MemoryStateStore` is the reference implementation and can simulate a restart; Daimon implements the contract with Postgres.

| Record | Invariant |
| --- | --- |
| Configuration revision | Immutable; reusing a revision number with different content conflicts. |
| Thread binding | Uses a generation compare-and-swap; one concurrent writer wins. |
| Provider operation | Is recorded as pending before I/O. Reusing the key with a different request conflicts. Only one caller can claim the send. |
| Turn lease | Allows one active root turn per binding slot; each acquisition gets a higher fence. |
| Event journal | Commits an append, its projection and the stream cursor together. Duplicate journal entries are ignored. |
| Usage | Applies a higher observation revision as a delta; lower revisions are ignored. |

Writes to an operation or journal require the active lease. Missing or foreign leases raise `ScopeViolation`; a superseded lease raises `StaleFence`.

Recovery follows the durable operation state. A successor can send a pending operation, reconcile a sent or outcome-unknown operation, and observe an accepted one. A lost lease does not prove a request was unsent. Drivers must keep provider timeouts within the lease lifetime and must not start I/O under an expired lease.

## Events, actions and approvals

An event has a type, session and turn identity, local sequence, timestamp, payload and provenance. Fixed event types validate their payload models. Provider-native payloads remain explicitly marked as native provenance.

Message deltas are previews. They do not complete a turn or establish billable usage. A corrected outcome is recorded as a reconciliation event for the same root turn.

The self-hosted driver remembers which turn requests asked the harness for their events while they are open and got an answer that was no error. `SelfHostedEvents.sent_open_events` says so without a request. It is evidence that the request was made, not that the turn was accepted.

The contract separates provider events from host actions. A driver reports a `RequiredAction`; the host decides whether to approve it and sends an action such as `UserToolConfirmation` or `UserToolResult`. The driver executes only the action the host supplies. Provider approval behavior belongs in the relevant driver contract; host policy stays in the host.

## Errors and usage

`MuxError` is the common base error. Shared errors include `InvalidConfig`, `UnsupportedCapability`, `ExtensionVersionError`, `ScopeViolation`, `ContinuityLost`, `BindingConflict`, `OperationConflict`, `MigrationUnsupported` and `ProviderError`.

`ProviderError.category` classifies provider failures as authentication, permission, missing resource, conflict, invalid request, rate limit, overload, upstream failure or transient network failure. If a driver cannot confirm whether a send succeeded, its receipt reports `outcome_unknown`; it must not describe that outcome as a definite failure.

A `UsageObservation` has an ID, revision and nullable token counts. A higher revision supersedes a lower revision for the same observation and is applied as a delta. Missing counts remain unknown, not zero. Cached and cache-write tokens are included in `input_tokens`; reasoning tokens are included in `output_tokens`. `native_meter` preserves the provider's original usage record.

## Public imports and tests

Each public module declares `__all__`. Import contract types from the module that defines them, errors from `mux.errors`, state APIs from `mux.state`, and driver APIs from `mux.drivers.<provider>`. Import driver names from their package. The public exception is `mux.drivers.selfhosted.wire`, which defines the `daimon-harness/0` wire format shared with its host and conformance kit. Other driver submodules are implementation details.

`mux.testing` is for tests; product code must not import it. It provides offline fakes and conformance runners. A new capability declared `native` or `emulated` needs an offline probe that exercises the driver's real entry point. A pending conformance check is not a pass.

Run the package checks from the repository root:

```bash
uv run pytest packages/mux
```

The public import contract is checked by `packages/mux/tests/test_public_exports.py`. Profile declarations are checked by `packages/mux/tests/test_profile_honesty.py`. Mux is also tested in a standalone environment without importing Daimon.
